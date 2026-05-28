from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import json, os, urllib.request, time, hashlib, threading
store = {} # A global dictionary to store key-value pairs
all_known_store = {}
# it extracts the environment variable from the container to used as the ID for each replica
my_id = int(os.environ.get("NODE_IDENTIFIER", "0"))
# It used to keep track a list of known servers
view = []
write_lock = threading.Lock()
shards = {}
suspected_down = set()
# Consistent hashing functions

VIRTUAL_NODES = 100

# Constructs a ring of a 100 shards and returns them via list of (token, shard_id)
def _build_ring():
    ring = []
    for shard_id in shards:
        for i in range(VIRTUAL_NODES):
            token = hashlib.md5(f"{shard_id}:{i}".encode()).hexdigest()
            ring.append((token, shard_id))
    ring.sort()
    return ring

# Hashes a key and iterates it through the ring until it's shard_id is found
def shard_for_key(key):
    if not shards:
        return None
    ring = _build_ring()
    key_hash = hashlib.md5(key.encode()).hexdigest()
    for token, shard_id in ring:
        if key_hash <= token:
            return shard_id
    return ring[0][1]  # wrap-around
 
# helps the node find which shard it is in by seraching for it's id in shards
def my_shard_id():
    for shard_id, nodes in shards.items():
        for node in nodes:
            if node["id"] == my_id:
                return shard_id
    return None
 
# given a shard return node with the samllest id which will be the primary
def primary_of_shard(shard_id):
    nodes = shards.get(shard_id, [])
    if not nodes:
        return None
    return min(nodes, key=lambda n: n["id"])

def nodes_from_shards(*shard_maps):
    nodes_by_id = {}
    for shard_map in shard_maps:
        for nodes in shard_map.values():
            for node in nodes:
                nodes_by_id[node["id"]] = node
    return list(nodes_by_id.values())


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
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        return
    # check if the primary node is reachable, if not return 503, service unavailable
    if not ping_node(ln["address"]):
        handler.send_response(503)
        handler.send_header("Content-Length", "0")
        handler.end_headers()
        return
    # it asks the node to retry the same request at the url
    handler.send_response(307)
    handler.send_header("Content-Length", "0")
    handler.send_header("Location", f"http://{ln['address']}{handler.path}")
    handler.end_headers()

# used for primary/backup replication, every backup node get a copy of write from the primary node, it will keep retry if the replication fail
def replicate_to_all(key, value):
    body = value
    headers = {"Content-Type": "text/plain", "Content-Length": str(len(body))}

    pending = {n["id"] for n in view if n["id"] != my_id}
    pending -= suspected_down
    deadline = time.time() + 2

    while pending and time.time() < deadline:
        pending &= {n["id"] for n in view}   # drop nodes no longer in the view
        for node in list(view):
            if node["id"] not in pending:
                continue
            url = f"http://{node['address']}/internal/replicate/{key}"
            try: #change fixed replicate all
                resp = send("PUT", url, body, headers)
                if resp.status == 200:
                    pending.discard(node["id"])
            except Exception:
                suspected_down.add(node["id"])
                pending.discard(node["id"])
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

class Handler(BaseHTTPRequestHandler):

    def drain_body(self):
        #read amount of bytes the request body is
        length = int(self.headers.get("Content-Length", 0))
        #if there is a body, read it off the socket and then throw it away
        if length:
            self.rfile.read(length)

    
    def do_GET(self):
        self.drain_body()
        if self.path == "/ping": #if messge is empty
            self.send_response(200) # just send a response
            self.send_header("Content-Length", "0") #tells client specifically that body is zero bytes
            self.end_headers()
            return
        elif self.path == "/internal/keys": #new internal keys
            migration_keys = dict(all_known_store)
            migration_keys.update(store)
            body = json.dumps({k: v.decode() for k, v in migration_keys.items()}).encode()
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
            
            # So this whole code is if the ring consistents of mutiple shards make sure the node is in the correct shard
            if shards:
                responsible_shard = shard_for_key(key)
                if responsible_shard != my_shard_id():
                    # wrong shard: redirect node to the correct one
                    ln = primary_of_shard(responsible_shard)
                    if ln is None:
                        self.send_response(500)
                        self.end_headers()
                        return
                    if not ping_node(ln["address"]):
                        self.send_response(503)
                        self.end_headers()
                        return
                    self.send_response(307)
                    self.send_header("Content-Length", "0")
                    self.send_header("Location", f"http://{ln['address']}{self.path}")
                    self.end_headers()
                    return


            if not is_primary(): #for strong consistency redirect to primary
                redirect_to_primary(self)
                return

            if key not in store: 
                self.send_response(404) #return 404 error
                self.send_header("Content-Length", "0")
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
        global view, shards, suspected_down
        if self.path == "/view": #if messge is empty
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                data = json.loads(body.decode("utf-8"))

                if "view" in data:
                    data = data["view"]

                old_shards = {
                    shard_id: [node.copy() for node in nodes]
                    for shard_id, nodes in shards.items()
                }

                shards = data
                suspected_down.clear()
                view = []
                for nodes in shards.values():
                    if any(n["id"] == my_id for n in nodes):
                        view = nodes
                        break
            except Exception:
                self.send_response(400)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            
            collected_store = dict(all_known_store)
            collected_store.update(store)
            for node in nodes_from_shards(old_shards, shards):
                if node["id"] == my_id:
                    continue
                try:
                    req = urllib.request.Request(
                        f"http://{node['address']}/internal/keys",
                        method="GET"
                    )
                    with urllib.request.urlopen(req, timeout=2) as resp:
                        payload = json.loads(resp.read().decode())
                    collected_store.update({k: v.encode() for k, v in payload.items()})
                except Exception:
                    pass

            all_known_store.clear()
            all_known_store.update(collected_store)

            current_shard = my_shard_id()
            filtered_store = {}
            if current_shard is not None:
                for key, value in collected_store.items():
                    if shard_for_key(key) == current_shard:
                        filtered_store[key] = value

            store.clear()
            store.update(filtered_store)

            self.send_response(200) # just send a response
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):]
            length = int(self.headers.get("Content-Length", 0))
            value = self.rfile.read(length)
            
            # return 500 when the shard was empty
            if not shards:
                store[key] = value
                self.send_response(500)
                self.send_header("Content-Length", "0")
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
            if my_shard_id() != target_shard:
                p = primary_of_shard(target_shard)
                if p is None:
                    self.send_response(500)
                    self.end_headers()
                    return
                if not ping_node(p["address"]):
                    self.send_response(503)
                    self.end_headers()
                    return
                self.send_response(307)
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return
            # the server belong to this shard, and check if it belong to the primary replica, if not redirect
            p = primary_of_shard(target_shard)
            if p is None:
                self.send_response(500)
                self.end_headers()
                return

            if p["id"] != my_id:
                if not ping_node(p["address"]):
                    self.send_response(503)
                    self.end_headers()
                    return
                self.send_response(307)
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return
            
            with write_lock:
                members = shards[target_shard]
                pending = {n["id"] for n in members if n["id"] != my_id}
                pending -= suspected_down
                deadline = time.time() + 2

                headers = {
                    "Content-Type": "text/plain",
                    "Content-Length": str(len(value))
                }

                while pending and time.time() < deadline:
                    for node in list(members):
                        if node["id"] not in pending:
                            continue
                        if not ping_node(node["address"]):
                            suspected_down.add(node["id"])
                            pending.discard(node["id"])
                            continue

                        try:
                            url = f"http://{node['address']}/internal/replicate/{key}"
                            resp = send("PUT", url, value, headers)
                            if resp.status == 200:
                                pending.discard(node["id"])
                        except Exception:
                            suspected_down.add(node["id"])
                            pending.discard(node["id"])

                    if pending:
                        time.sleep(0.1)

                store[key] = value
                all_known_store[key] = value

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
            all_known_store[key] = value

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
