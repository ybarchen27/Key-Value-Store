from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

import hashlib
import json
import os
import threading
import time
import urllib.request

store = {}
versions = {}
# it extracts the environment variable from the container to used as the ID for each replica
my_id = int(os.environ.get("NODE_IDENTIFIER", "0"))
# It used to keep track a list of known servers
view = []
write_lock = threading.Lock()
state_lock = threading.RLock()
shards = {}
ring = []
logical_clock = 0
view_epoch = 0
# Consistent hashing functions

VIRTUAL_NODES = 100

# Constructs a ring of a 100 shards and returns them via list of (token, shard_id)
def _build_ring(shard_map=None):
    if shard_map is None:
        shard_map = shards
    ring = []
    for shard_id in shard_map:
        for i in range(VIRTUAL_NODES):
            token = hashlib.md5(f"{shard_id}:{i}".encode()).hexdigest()
            ring.append((token, shard_id))
    ring.sort()
    return ring

# Hashes a key and iterates it through the ring until it's shard_id is found
def shard_for_key_on_ring(key, ring):
    if not ring:
        return None
    key_hash = hashlib.md5(key.encode()).hexdigest()
    for token, shard_id in ring:
        if key_hash <= token:
            return shard_id
    return ring[0][1]  # wrap-around


def shard_for_key(key, shard_map=None):
    if shard_map is None:
        return shard_for_key_on_ring(key, ring)
    return shard_for_key_on_ring(key, _build_ring(shard_map))

# helps the node find which shard it is in by searching for it's id in shards
def my_shard_id():
    for shard_id, nodes in shards.items():
        for node in nodes:
            if node["id"] == my_id:
                return shard_id
    return None

# given a shard return node with the smallest id which will be the primary
def primary_of_shard(shard_id):
    nodes = shards.get(shard_id, [])
    if not nodes:
        return None
    return min(nodes, key=lambda n: n["id"])

# Helper functions
# # it builds a http request object and doing the send operation, if no response send back within 2 sec, system will failed.
def send(method, url, body=b"", headers=None, timeout=2):
    if headers is None:
        headers = {}
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    return urllib.request.urlopen(req, timeout=timeout)


def next_version():
    global logical_clock
    with state_lock:
        logical_clock += 1
        return (view_epoch, logical_clock, my_id)


def apply_record(key, value, version):
    global logical_clock
    version = tuple(version)
    with state_lock:
        logical_clock = max(logical_clock, version[1])
        if version < versions.get(key, (-1, -1, -1)):
            return False
        store[key] = value
        versions[key] = version
        return True


def encode_records(records):
    payload = {
        key: {
            "value": value.decode("ascii"),
            "version": list(version),
        }
        for key, (value, version) in records.items()
    }
    return json.dumps({"records": payload}).encode()


def send_records(node, records, timeout=2):
    if not records:
        return True
    if node["id"] == my_id:
        accepted = True
        for key, (value, version) in records.items():
            accepted = apply_record(key, value, version) and accepted
        return accepted

    body = encode_records(records)
    headers = {
        "Content-Type": "application/json",
        "Content-Length": str(len(body)),
    }
    try:
        response = send(
            "PUT",
            f"http://{node['address']}/internal/bulk",
            body,
            headers,
            timeout=timeout,
        )
        accepted = response.headers.get("X-Records-Accepted", "true")
        return response.status == 200 and accepted.lower() == "true"
    except Exception:
        return None


def migration_coordinator(old_nodes, new_shards):
    new_ids = {
        node["id"]
        for nodes in new_shards.values()
        for node in nodes
    }
    survivors = [node for node in old_nodes if node["id"] in new_ids]
    if not survivors:
        return None
    return min(survivors, key=lambda node: node["id"])


def replicate_in_current_view(key, value, version):
    acked_ids = set()
    while True:
        epoch = view_epoch
        target_shard = shard_for_key(key)
        members = list(shards.get(target_shard, []))
        if not members or not any(n["id"] == my_id for n in members):
            return False

        rejected = False
        for node in members:
            if node["id"] == my_id or node["id"] in acked_ids:
                continue
            result = send_records(node, {key: (value, version)}, timeout=0.5)
            if result is True:
                acked_ids.add(node["id"])
            elif result is False:
                rejected = True

        if rejected:
            return False
        if view_epoch != epoch:
            acked_ids.clear()
            continue
        if all(n["id"] == my_id or n["id"] in acked_ids for n in members):
            return apply_record(key, value, version)
        time.sleep(0.1)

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
        if self.path == "/ping": #if message is empty
            self.send_response(200) # just send a response
            self.send_header("Content-Length", "0") #tells client specifically that body is zero bytes
            self.end_headers()
            return
        elif self.path == "/internal/keys": #new internal keys
            with state_lock:
                snapshot = dict(store)
            body = json.dumps({k: v.decode() for k, v in snapshot.items()}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        elif self.path.startswith("/data/"): #if message contains data
            key = self.path[len("/data/"):] #get key from data

            if shards:
                # So this whole code is if the ring consists of multiple shards make sure the node is in the correct shard
                responsible_shard = shard_for_key(key)
                if responsible_shard != my_shard_id():
                    # wrong shard: redirect node to the correct one
                    ln = primary_of_shard(responsible_shard)
                    if ln is None:
                        self.send_response(500)
                        self.send_header("Content-Length", "0")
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

                # Read guard: if any shard peer is unreachable, we may be
                # a deposed primary — refuse to serve potentially stale data
                for node in view:
                    if node["id"] != my_id and not ping_node(node["address"]):
                        self.send_response(503)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return

                with state_lock:
                    value = store.get(key)
                if value is None:
                    self.send_response(404) #return 404 error
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(value)))
                self.end_headers()
                self.wfile.write(value)
                return

            # if no view yet, just make it check the key, if not exist, return 404
            if key not in store:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            value = store[key]
            self.send_response(200)
            self.send_header("Content-Length", str(len(value)))
            self.end_headers()
            self.wfile.write(value)
            return

        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_PUT(self):
        global view, shards, view_epoch, ring
        if self.path == "/view": #if message is empty
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length)
                data = json.loads(body.decode("utf-8"))

                if "view" in data:
                    data = data["view"]

                if not isinstance(data, dict):
                    raise ValueError("view must be a shard map")
                for nodes in data.values():
                    if not isinstance(nodes, list):
                        raise ValueError("shard members must be lists")
                    for node in nodes:
                        if (
                            not isinstance(node, dict)
                            or not isinstance(node.get("id"), int)
                            or not isinstance(node.get("address"), str)
                        ):
                            raise ValueError("invalid node")

                old_shards = {
                    shard_id: [node.copy() for node in nodes]
                    for shard_id, nodes in shards.items()
                }
                old_ring = _build_ring(old_shards)
                with state_lock:
                    old_store = dict(store)
                    old_versions = dict(versions)

                shards = data
                new_ring = _build_ring(shards)
                ring = new_ring

                view_epoch += 1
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

            batches = {}
            for old_shard_id, old_nodes in old_shards.items():
                coordinator = migration_coordinator(old_nodes, shards)
                if coordinator is not None and coordinator["id"] != my_id:
                    continue

                old_member_ids = {node["id"] for node in old_nodes}
                for key, value in old_store.items():
                    if shard_for_key_on_ring(key, old_ring) != old_shard_id:
                        continue

                    new_shard_id = shard_for_key_on_ring(key, new_ring)
                    if new_shard_id is None:
                        continue

                    if new_shard_id != old_shard_id:
                        recipients = shards.get(new_shard_id, [])
                    else:
                        recipients = [
                            node
                            for node in shards.get(new_shard_id, [])
                            if node["id"] not in old_member_ids
                        ]

                    record = (value, old_versions.get(key, (0, 0, my_id)))
                    for node in recipients:
                        batches.setdefault(node["id"], (node, {}))[1][key] = record

            # Push any stranded keys this node is holding from a previous
            # failed handoff (e.g. after a partitioned removal and re-heal)
            my_old_shard = None
            for sid, nodes in old_shards.items():
                if any(n["id"] == my_id for n in nodes):
                    my_old_shard = sid
                    break

            for key, value in old_store.items():
                if shard_for_key_on_ring(key, old_ring) == my_old_shard:
                    continue
                new_shard_id = shard_for_key_on_ring(key, new_ring)
                if new_shard_id is None:
                    continue
                new_owners = shards.get(new_shard_id, [])
                if any(n["id"] == my_id for n in new_owners):
                    continue
                record = (value, old_versions.get(key, (0, 0, my_id)))
                for node in new_owners:
                    batches.setdefault(node["id"], (node, {}))[1][key] = record

            failed_keys = set()
            for node, records in batches.values():
                result = send_records(node, records, timeout=1)
                attempts = 0
                while result is not True and attempts < 2:
                    time.sleep(0.25)
                    result = send_records(node, records, timeout=1)
                    attempts += 1
                if result is not True:
                    failed_keys.update(records.keys())

            current_shard = my_shard_id()
            with state_lock:
                for key in list(store):
                    if key in failed_keys:
                        continue
                    if (
                        current_shard is None
                        or shard_for_key_on_ring(key, new_ring) != current_shard
                    ):
                        del store[key]
                        versions.pop(key, None)

            self.send_response(200) # just send a response
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        elif self.path.startswith("/data/"): #if message contains data
            key = self.path[len("/data/"):]
            length = int(self.headers.get("Content-Length", 0))
            value = self.rfile.read(length)

            # return 500 when the shard was empty
            if not shards:
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            # use consistent hashing to determine which shard own the keys
            target_shard = shard_for_key(key)
            # if no shard found or target shard exist but no replicas nodes, return 500
            if target_shard is None or not shards.get(target_shard):
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            # check if the server belong to the shard that responsible for this key
            if my_shard_id() != target_shard:
                p = primary_of_shard(target_shard)
                if p is None:
                    self.send_response(500)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(307)
                self.send_header("Content-Length", "0")
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return
            # the server belong to this shard, and check if it belong to the primary replica, if not redirect
            p = primary_of_shard(target_shard)
            if p is None:
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if p["id"] != my_id:
                # check if the primary node is reachable, if not return 503, service unavailable
                if not ping_node(p["address"]):
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(307)
                self.send_header("Content-Length", "0")
                self.send_header("Location", f"http://{p['address']}{self.path}")
                self.end_headers()
                return

            with write_lock:
                version = next_version()
                if not replicate_in_current_view(key, value, version):
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        elif self.path == "/internal/bulk":
            try:
                length = int(self.headers.get("Content-Length", 0))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                records = payload["records"]
                accepted = True
                for key, record in records.items():
                    accepted = apply_record(
                        key,
                        record["value"].encode("ascii"),
                        tuple(record["version"]),
                    ) and accepted
            except Exception:
                self.send_response(400)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            self.send_response(200)
            self.send_header("X-Records-Accepted", str(accepted).lower())
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        # elif self.path.startswith("/internal/replicate/"):
        #     key = self.path[len("/internal/replicate/"):]
        #     # it reads the request body size
        #     length = int(self.headers.get("Content-Length", 0))
        #     # it extracts the values linked to the key based on the length we extracted
        #     value = self.rfile.read(length)
        #     counter = int(self.headers.get("X-Version-Counter", "0"))
        #     node_id = int(self.headers.get("X-Version-Node", str(my_id)))
        #     apply_record(key, value, (counter, node_id))

        #     self.send_response(200)
        #     self.send_header("Content-Length", "0")
        #     self.end_headers()
        #     return

        # return 404 not found if the path was invalid
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

if __name__ == "__main__":
    # It lets the server handle multiple requests at once
    port = int(os.environ.get("PORT", "8081"))
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.serve_forever()
    