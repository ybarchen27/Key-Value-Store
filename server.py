from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import json, os, urllib.request, time, threading
import hashlib
store = {} # A global dictionary to store key-value pairs
# it extracts the environment variable from the container to used as the ID for each replica
my_id = int(os.environ.get("NODE_IDENTIFIER", "0"))
# It used to keep track a list of known servers
view = []
write_lock = threading.Lock()

# Helper functions
# # it builds a http request object and doing the send operation, if no response send back within 2 sec, system will failed.
def send(method, url, body=b"", headers={}):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    return urllib.request.urlopen(req, timeout=2)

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
                resp = send("PUT", url, body, headers)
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
    
shards = {}        # shard_id -> list of nodes
my_shard = None
VIRTUAL_NODES = 60

# hash function that maps key and virtual nodes into numeric format for the hash ring
def hash_int(s):
    return int(hashlib.sha256(s.encode()).hexdigest(), 16)

def shard_for_key(key):
    if not shards:
        return None

    best = None
    for shard_id in shards:
        for i in range(VIRTUAL_NODES):
            # hash the virtual node
            h = hash_int(f"{shard_id}:{i}")
            # we want to choose the shared that are clockwise after the key and its virtual node has smallest hash value
            if best is None or h >= hash_int(key) and h < best[0]:
                best = (h, shard_id)
    # shared virtual node was available, return the shard_id
    if best is not None:
        return best[1]

    smallest_hash = None
    smallest_shard = None
    # if there are no clockwise shard after the key, we just pick the smallest shrard in the ring and return it
    for sid in shards:
        for i in range(VIRTUAL_NODES):
            vnode_name = f"{sid}:{i}"
            vnode_hash = hash_int(vnode_name)
            if smallest_hash is None or vnode_hash < smallest_hash:
                smallest_hash = vnode_hash
                smallest_shard = sid
    return smallest_shard
# def local_view():
#     if my_shard is None:
#         return []
#     return shards.get(my_shard, [])

# It chooses the replicas that has smallest id as primary replica
def primary_node_for(shard_id):
    members = shards.get(shard_id, [])
    if not members:
        return None
    return min(members, key=lambda n: n["id"])
# it check if the server id belong to the specific shard
def am_in_shard(shard_id):
    return any(n["id"] == my_id for n in shards.get(shard_id, []))

# it check if the server is the primary replica of for this specific shard
def is_primary_for(shard_id):
    p = primary_node_for(shard_id)
    return p is not None and p["id"] == my_id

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
            
            ln = primary_node()
            if ln is not None and ln["id"] != my_id:
                try:
                    req = urllib.request.Request(
                        f"http://{ln['address']}/internal/keys",
                        method="GET"
                    )
                    with urllib.request.urlopen(req, timeout=2) as resp:
                        payload = json.loads(resp.read().decode())
                    new_store = {k: v.encode() for k, v in payload.items()}
                    store.clear()
                    store.update(new_store)
                except Exception:
                    pass

            self.send_response(200) # just send a response
            self.end_headers()
            return
        elif self.path.startswith("/data/"):
            key = self.path[len("/data/"):]
            length = int(self.headers.get("Content-Length", 0))
            value = self.rfile.read(length)
            
            # return 500 when the shard was empty
            if not shards:
                self.send_response(500)
                self.end_headers()
                return
            # use consistent hashing to determine which shard own the keys
            target_shard = shard_for_key(key)
            # if no shard found or target shard exist but no replicas nodes, return 500
            if target_shard is None or not shards.get(target_shard):
                self.send_response(500)
                self.end_headers()
                return
            # check if the server belong to the shard that responsible for this key
            if not am_in_shard(target_shard):
                p = primary_node_for(target_shard)
                self.send_response(307)
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return
            # the server belong to this shard, and check if it belong to the primary replica, if not redirect
            if not is_primary_for(target_shard):
                p = primary_node_for(target_shard)
                self.send_response(307)
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return

            with write_lock:
                members = shards[target_shard]
                pending = {n["id"] for n in members if n["id"] != my_id}

                headers = {
                    "Content-Type": "text/plain",
                    "Content-Length": str(len(value))
                }

                while pending:
                    for node in list(members):
                        if node["id"] not in pending:
                            continue

                        try:
                            url = f"http://{node['address']}/internal/replicate/{key}"
                            resp = send("PUT", url, value, headers)
                            if resp.status == 200:
                                pending.discard(node["id"])
                        except Exception:
                            pass

                    if pending:
                        time.sleep(0.1)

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
    server = ThreadingHTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
