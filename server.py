from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import json, os, urllib.request, time, threading
store = {} # A global dictionary to store key-value pairs
# it extracts the environment variable from the container to used as the ID for each replica
my_id = int(os.environ.get("NODE_IDENTIFIER", "0"))
# It used to keep track a list of known servers
view = []
write_lock = threading.Lock()

# Helper functions
# # it builds a http request object and doing the send operation, if no response send back within 2 sec, system will failed.
def send(method, url, body=b"", headers={}, timeout=2):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    return urllib.request.urlopen(req, timeout=timeout)

# it helps to decide primary node for the operation, which the node with the smallest id will be primary node
def primary_node():
    if not view:
        return None
    return min(view, key=lambda n: n["id"])

# it checks if the node is a primary node or not 
def is_primary():
    ln = primary_node()
    return ln is not None and ln["id"] == my_id

# it used to redirect the request when the node send the request to the backup node instead of the primary node
def redirect_to_primary(handler):
    ln = primary_node()
    # if the server has not receive a view yet, return 500
    if ln is None:
        handler.send_response(500)
        handler.end_headers()
        return
    # check if the primary node is reachable, if not return 503, service unavailable
    if not ping_node(ln["address"]):
        handler.send_response(503)
        handler.end_headers()
        return
    # it asks the node to retry the same request at the url
    handler.send_response(307)
    handler.send_header("Location", f"http://{ln['address']}{handler.path}")
    handler.end_headers()

# used for primary/backup replication, every backup node get a copy of write from the primary node, it will keep retry if the replication fail
def replicate_to_all(key, value):
    body = value
    headers = {"Content-Type": "text/plain", "Content-Length": str(len(body))}

    pending = {n["id"] for n in view if n["id"] != my_id}

    while pending:
        pending &= {n["id"] for n in view}   # drop nodes no longer in the view
        for node in list(view):
            if node["id"] not in pending:
                continue
            url = f"http://{node['address']}/internal/replicate/{key}"
            try:
                resp = send("PUT", url, body, headers, timeout = 5)
                if resp.status == 200:
                    pending.discard(node["id"])
            except Exception:
                pass
        if pending:
            time.sleep(0.1)

# returns True if the node at address responds to a liveness check
# within timeout seconds, False otherwise
def ping_node(address, timeout = 0.3):
    try:
        request = urllib.request.Request(f"http://{address}/ping", method = "GET")
        with urllib.request.urlopen(request, timeout = timeout) as response:
            return response.status == 200
    except Exception:
        return False

def sync_store_from(node):
    req = urllib.request.Request(
        f"http://{node['address']}/internal/keys",
        method="GET"
    )
    with urllib.request.urlopen(req, timeout=2) as resp:
        payload = json.loads(resp.read().decode())
        with write_lock:
            for key, value in payload.items():
                store[key] = value.encode()

class Handler(BaseHTTPRequestHandler):
    
    def do_GET(self):
        if self.path == "/ping": #if messge is empty
            self.send_response(200) # just send a response
            self.end_headers()
            return
        elif self.path == "/internal/keys": #new internal keys
            body = json.dumps({k: v.decode() for k, v in store.items()}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):] #get key from data
            if not view:
                # if no view yet, just make it check the key, if not exist, return 404
                if key not in store:
                    self.send_response(404)
                    self.end_headers()
                    return

                value = store[key]
                self.send_response(200)
                self.send_header("Content-Length", str(len(value)))
                self.end_headers()
                self.wfile.write(value)
                return

            if not is_primary(): #for strong consistency redirect to primary
                redirect_to_primary(self)
                return

            if key not in store: 
                self.send_response(404) #return 404 error
                self.end_headers()
                return
            else:
                value = store[key]
                self.send_response(200)
                self.send_header("Content-Length", str(len(value)))
                self.end_headers()
                self.wfile.write(value)
                return
    
    def do_PUT(self):
        global view
        if self.path == "/view": #if messge is empty
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                data = json.loads(body.decode("utf-8"))

                if "view" in data:
                    data = data["view"]

                view = data["defaultShard"]
            except Exception:
                self.send_response(400)
                self.end_headers()
                return
            
            # Existing replicas may be stale after being removed and later
            # re-added. Backups refresh from the current primary on every view
            # install instead of syncing only when their store is empty.
            primary = primary_node()
            if primary is not None and primary["id"] != my_id:
                try:
                    sync_store_from(primary)
                except Exception:
                    pass
            elif not store:
                # A brand-new lowest-ID node becomes primary immediately, so
                # bootstrap it from any reachable replica in the new view.
                for node in view:
                    if node["id"] == my_id:
                        continue
                    try:
                        sync_store_from(node)
                        break
                    except Exception:
                        continue

            self.send_response(200) # just send a response
            self.end_headers()
            return
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):]
            length = int(self.headers.get("Content-Length", 0))
            value = self.rfile.read(length)
            # if the node has no view, return 200
            if not view:
                store[key] = value
                self.send_response(200)
                self.end_headers()
                return
            # Check if the node is primary, if not redirect it to the primary node for the write
            if not is_primary():
                redirect_to_primary(self)
                return

            with write_lock:
                replicate_to_all(key, value)
                store[key] = value

            self.send_response(200)
            self.end_headers()
            return
        elif self.path.startswith("/internal/replicate/"):
            key = self.path[len("/internal/replicate/"):]
            # it reads the request body size
            length = int(self.headers.get("Content-Length", 0))
            # it extracts the values linked to the key based on the length we extracted
            value = self.rfile.read(length)

            store[key] = value

            self.send_response(200)
            self.end_headers()
            return

        # return 404 not found if the path was invalid
        self.send_response(404)
        self.end_headers()

if __name__ == "__main__":
    # It lets the server handle multiple requests at once
    ThreadingHTTPServer.request_queue_size = 128
    server = ThreadingHTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
