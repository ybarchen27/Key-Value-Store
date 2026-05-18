from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import json, os, threading, urllib.request, time
store = {} # A global dictionary to store key-value pairs
# it extracts the environment variable from the container to used as the ID for each replica
my_id = int(os.environ.get("NODE_IDENTIFIER", "0"))
# It used to keep track a list of known servers
view = []
view_ready = False
state_lock = threading.RLock()
write_lock = threading.Lock()


# Helper functions
# # it builds a http request object and doing the send operation, if no response send back within 2 sec, system will failed.
def send(method, url, body=b"", headers={}):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    return urllib.request.urlopen(req, timeout=2)

# it helps to decide primary node for the operation, which the node with the smallest id will be primary node
def primary_node():
    with state_lock:
        if not view or not view_ready:
            return None
        return min(view, key=lambda n: n["id"])

def primary_node_in_installed_view():
    with state_lock:
        if not view:
            return None
        return min(view, key=lambda n: n["id"])

def current_view_ready():
    with state_lock:
        return bool(view) and view_ready

def validate_view(data):
    if "view" in data:
        data = data["view"]

    if not isinstance(data, dict):
        raise ValueError("view must be an object")

    new_view = data["defaultShard"]
    if not isinstance(new_view, list):
        raise ValueError("defaultShard must be a list")

    seen_ids = set()
    for node in new_view:
        if not isinstance(node, dict):
            raise ValueError("node must be an object")
        if not isinstance(node.get("address"), str):
            raise ValueError("node address must be a string")
        if not isinstance(node.get("id"), int):
            raise ValueError("node id must be an integer")
        if node["id"] in seen_ids:
            raise ValueError("duplicate node id")
        seen_ids.add(node["id"])

    return new_view

def sync_candidates(old_view, new_view):
    old_ids = {node["id"] for node in old_view}
    survivor_peers = [
        node for node in new_view
        if node["id"] != my_id and node["id"] in old_ids
    ]
    if survivor_peers:
        return sorted(survivor_peers, key=lambda n: n["id"])

    new_primary = min(new_view, key=lambda n: n["id"]) if new_view else None
    if new_primary is not None and new_primary["id"] != my_id:
        return [new_primary]

    return []

def copy_store_from_peer(node):
    req = urllib.request.Request(
        f"http://{node['address']}/internal/keys",
        method="GET"
    )
    with urllib.request.urlopen(req, timeout=2) as resp:
        payload = json.loads(resp.read().decode())
        return {k: v.encode() for k, v in payload.items()}

def apply_view_change(new_view, old_view):
    global view, view_ready

    with state_lock:
        candidates = sync_candidates(old_view, new_view)
        needs_sync = bool(candidates)
        view_ready = False

    synced_store = None
    if needs_sync:
        while synced_store is None:
            for node in candidates:
                try:
                    synced_store = copy_store_from_peer(node)
                    break
                except Exception:
                    continue
            if synced_store is None:
                time.sleep(0.2)

    with state_lock:
        if synced_store is not None:
            store.clear()
            store.update(synced_store)
        view = new_view
        view_ready = True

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
    # it asks the node to retry the same request at the url
    handler.send_response(307)
    handler.send_header("Location", f"http://{ln['address']}{handler.path}")
    handler.end_headers()

# used for primary/backup replication, every backup node get a copy of write from the primary node, it will keep retry if the replication fail
def replicate_to_all(key, value):
    body = value
    headers = {
        "Content-Type": "text/plain",
        "Content-Length": str(len(body)),
        "X-Node-Id": str(my_id),
    }

    with state_lock:
        current_view = list(view)

    for node in current_view:
        if node["id"] == my_id:
            continue

        url = f"http://{node['address']}/internal/replicate/{key}"

        while True:
            with state_lock:
                node_still_in_view = any(current_node["id"] == node["id"] for current_node in view)
            if not node_still_in_view:
                break

            try:
                send("PUT", url, body, headers)
                break
            except Exception:
                time.sleep(0.2)

# returns True if the node at address responds to a liveness check
# within timeout seconds, False otherwise
def ping_node(address, timeout = 0.3):
    try:
        request = urllib.request.Request(f"http://{address}/ping", method = "GET")
        with urllib.request.urlopen(request, timeout = timeout) as response:
            return response.status == 200
    except Exception:
        return False

class Handler(BaseHTTPRequestHandler):
    
    def do_GET(self):
        if self.path == "/ping": #if messge is empty
            self.send_response(200) # just send a response
            self.end_headers()
            return
        elif self.path == "/internal/keys": #new internal keys
            with write_lock:
                with state_lock:
                    body = json.dumps({k: v.decode() for k, v in store.items()}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):] #get key from data
            if not current_view_ready():
                with write_lock:
                    with state_lock:
                        if key not in store:
                            self.send_response(404)
                            self.end_headers()
                            return
                        value = store[key]
                self.send_response(200)
                self.end_headers()
                self.wfile.write(value)
                return

            if not is_primary(): #for strong consistency redirect to primary
                redirect_to_primary(self)
                return

            with write_lock:
                with state_lock:
                    if key not in store:
                        self.send_response(404)
                        self.end_headers()
                        return
                    value = store[key]
            self.send_response(200) #return regular reponse
            self.end_headers()
            self.wfile.write(value)
            return

    def do_PUT(self):
        if self.path == "/view": #if messge is empty
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                data = json.loads(body.decode("utf-8"))

                new_view = validate_view(data)
            except Exception:
                self.send_response(400)
                self.end_headers()
                return

            with state_lock:
                old_view = list(view)
                old_ids = {node["id"] for node in view}
                adds_node = any(node["id"] not in old_ids for node in new_view)
                has_data = bool(store)

            if adds_node and has_data:
                with write_lock:
                    apply_view_change(new_view, old_view)
            else:
                apply_view_change(new_view, old_view)

            self.send_response(200) # just send a response
            self.end_headers()
            return
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):]
            length = int(self.headers.get("Content-Length", 0))
            value = self.rfile.read(length)
            with write_lock:
                # Before a view is installed, behave like a single-node store.
                if not current_view_ready():
                    with state_lock:
                        store[key] = value
                    self.send_response(200)
                    self.end_headers()
                    return
                # Check if the node is primary, if not redirect it to the primary node for the write
                if not is_primary():
                    redirect_to_primary(self)
                    return

                replicate_to_all(key, value)
                with state_lock:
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

            with write_lock:
                try:
                    sender_id = int(self.headers.get("X-Node-Id", ""))
                except Exception:
                    self.send_response(403)
                    self.end_headers()
                    return

                primary = primary_node_in_installed_view()
                if primary is None or sender_id != primary["id"]:
                    self.send_response(403)
                    self.end_headers()
                    return

                with state_lock:
                    store[key] = value

            self.send_response(200)
            self.end_headers()
            return

        # return 404 not found if the path was invalid
        self.send_response(404)
        self.end_headers()

if __name__ == "__main__":
    # It lets the server handle multiple requests at once
    server = ThreadingHTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
