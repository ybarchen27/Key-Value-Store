from http.server import HTTPServer, BaseHTTPRequestHandler
from http.cookies import SimpleCookie
import json
import os
import base64
import re
import threading
import requests 
import time
import sys 
from socketserver import ThreadingMixIn
import socket

class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    timeout = 30
    request_queue_size = 500


NODE_ID = int(os.environ.get("NODE_IDENTIFIER", 0))
N = int(os.environ.get("N", 5))
COOKIE_NAME = "causal-context"
KEY_RE = re.compile(r"^[0-9a-zA-Z-]{0,128}$")
# used to protect shared data, because our servers are multi-threaded, multiple requests might happen at once
store_lock = threading.Lock()
dirty_keys = {}
# store[key] = {"value": bytes, "vc": {node_id: counter}, "node": node_id}
store = {}
 
# Known peers from /view: [{"address": "ip:port", "id": node_id}, ...]
peers = []
 
# This node's current logical counter
my_counter = 0

# ---------------------------------------------------------------------------
# Container name helpers
# ---------------------------------------------------------------------------
 
def get_container_prefix():
    """
    """
    try:
        with open("/etc/hosts") as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 2 and parts[0] not in ("127.0.0.1", "::1", ""):
                    for name in parts[1:]:
                        if "node" in name and "_" in name:
                            idx = name.find("_node_")
                            if idx != -1:
                                return name[:idx]
    except Exception:
        pass
    return "kvs_hw3_0"
 
CONTAINER_PREFIX = get_container_prefix()
print(f"Container prefix: {CONTAINER_PREFIX}", file=sys.stderr, flush=True)



# ---------------------------------------------------------------------------
# Vector clock helpers
# ---------------------------------------------------------------------------
    
def vc_compare(vc1, vc2):
    """
    Yuval Bar-Chen
    Compare two vector clocks a and b.
    Returns 'before', 'after', 'equal', or 'concurrent'.
    """
    keys = set(vc1) | set(vc2)

    #checks if the the values of  vector clock 1 are smaller or bigger than vector clock 2
    vc1_leq_vc2 = all(vc1.get(k, 0) <= vc2.get(k, 0) for k in keys)
    vc2_leq_vc1 = all(vc2.get(k, 0) <= vc1.get(k, 0) for k in keys)

    if vc1_leq_vc2 and vc2_leq_vc1:
        return 'equal'
    elif vc1_leq_vc2:
        return 'before'
    elif vc2_leq_vc1:
        return 'after'
    else:
        return 'concurrent'
    
def vc_merge(a, b):
    """
    Amisha Kandi
    Returns a new vector clock that is the element-wise max of a and b.
    Used on PUT to merge the client's context into the new write's version.
    """
    res = {} # build merged clock
    # makes a list of all node IDs from both vector clocks
    allKeys = list(a.keys()) + list(b.keys())
    for k in allKeys:
        # for each node, takes the higher count between the two clocks
        # if a node is missing from one clock, treat it as 0
        res[k] = max(a.get(k, 0), b.get(k, 0))
    return res
 
 
def should_503(client_context, key, stored_entry):
    """
    Darlene Harsana
    Returns True if we must return 503.
    Called during GET to check if our stored value is causally
    behind what the client has already seen.
    """
    if not client_context:
        return False

    required_context = expand_context(client_context)

    # If the client has already observed some version of this key, replying
    # with "no value yet" would move the client backward in causal history.

    if stored_entry is None:
        return key in required_context

    # Add comments
    stored_vc = normalize_vc(stored_entry.get("vc", {}))
    if key in required_context:
        seen_vc = normalize_vc(required_context[key].get("vc", {}))
        seen_node = required_context[key].get("node", 0)
        result = entry_total_order_compare(
            {"vc": stored_vc, "node": stored_entry.get("node", NODE_ID)},
            {"vc": seen_vc, "node": seen_node}
        )
        if result < 0:
            return True

    return False

# Since we used JSON to encode cookie, and JSON made the key to be string type, which will cause mismatch comparsion when decoding
def normalize_vc(vc):
    """
    Jackson
    Ensure vector clock keys/values are ints.
    """
    if vc is None:
        return {}
    out = {}
    for k, v in vc.items():
        out[int(k)] = int(v)
    return out

def merge_context_entry(context, key, entry):
    existing = context.get(key)
    incoming = {
        "vc": normalize_vc(entry.get("vc", {})),
        "node": int(entry.get("node", 0)),
    }
    if existing is None or entry_total_order_compare(incoming, existing) > 0:
        context[key] = incoming

def absorb(context, key, entry):
    merge_context_entry(context, key, {"vc": entry.get("vc", {}), "node": entry.get("node", 0)})
    for dep_key, dep_entry in entry.get("deps", {}).items():
        merge_context_entry(context, dep_key, dep_entry)

def expand_context(context):
    expanded = {}
    for key, entry in context.items():
        merge_context_entry(expanded, key, entry)
        for dep_key, dep_entry in entry.get("deps", {}).items():
            merge_context_entry(expanded, dep_key, dep_entry)
    return expanded

def entry_metadata(entry):
    metadata = {
        "vc": dict(normalize_vc(entry.get("vc", {}))),
        "node": int(entry.get("node", NODE_ID)),
    }
    deps = expand_context(entry.get("deps", {}))
    if deps:
        metadata["deps"] = deps
    return metadata

"""It used to determine which version of the key win during the eventual consistency merge
jackson"""
def entry_total_order_compare(a, b):
    rel = vc_compare(a["vc"], b["vc"])
    if rel == "before":
        return -1
    if rel == "after":
        return 1
    if rel == "equal":
        if a["node"] < b["node"]:
            return -1
        if a["node"] > b["node"]:
            return 1
        return 0
    # A replica must order concurrent writes it processes by processing order.
    # For versions created by the same replica, its own vector-clock component
    # is the monotonic local sequence number, even when the clients brought
    # different remote histories that make the full clocks concurrent.
    if a["node"] == b["node"]:
        node_id = int(a["node"])
        a_counter = normalize_vc(a["vc"]).get(node_id, 0)
        b_counter = normalize_vc(b["vc"]).get(node_id, 0)
        if a_counter < b_counter:
            return -1
        if a_counter > b_counter:
            return 1
        return 0

    # Concurrent writes from different replicas use node id as the tiebreaker.
    if a["node"] < b["node"]:
        return -1
    if a["node"] > b["node"]:
        return 1
    return 0


# ---------------------------------------------------------------------------
# Cookie helpers
# ---------------------------------------------------------------------------
 
def parse_cookie(headers):
    """
    Jackson
    Parse the Cookie header from an incoming request.
    Returns the client's causal context as a dict:
      {key: {"vc": {node_id(int): counter}, "node": node_id(int)}}
    Returns {} if no cookie or cookie is malformed.
    """
    raw = headers.get("Cookie")
    if not raw:
        return {}

    try:
        # SimpleCookie is a cookie parser that understands the cookie format and turn it into object that can query by name
        cookie = SimpleCookie()
        cookie.load(raw)
        morsel = cookie.get(COOKIE_NAME)
        if morsel is None:
            return {}
        # convert the ascii string cookie to byte format
        encoded = morsel.value.encode("ascii")
        # (-len(encoded) % 4) used to calculate how many = padding needed for the so the base64 string length becomes a multiple of 4, because we previously removes all the padding to save the storage
        decoded = base64.urlsafe_b64decode(encoded + b"=" * (-len(encoded) % 4))
        # decode the bytes to the JSON text and json.load() turn JSON into python object
        obj = json.loads(decoded.decode("utf-8"))

        out = {}
        for key, val in obj.items():
            entry = {
                "vc": normalize_vc(val.get("vc", {})),
                "node": int(val.get("node", 0)),
            }
            deps = {}
            for dep_key, dep_val in val.get("deps", {}).items():
                deps[dep_key] = {
                    "vc": normalize_vc(dep_val.get("vc", {})),
                    "node": int(dep_val.get("node", 0)),
                }
            if deps:
                entry["deps"] = deps
            out[key] = entry
        return out
    except Exception:
        return {}

def make_cookie(context):
    """
    Jackson
    Encode a causal context dict into a Set-Cookie header value string.
    context: {key: {"vc": {node_id: counter}, "node": node_id}}
    """
    serializable = {}
    for key, val in context.items():
        # get vector clock from val
        raw_vc = val.get("vc", {})
        # normalize vc to ensure all the key/val are int before transform to JSON
        normalized_vc = normalize_vc(raw_vc)
        # build a new vc dict with string keys for JSON
        vc_dict = {}
        for k, v in normalized_vc.items():
            # make sure the key is string
            new_key = str(int(k))
            # make sure the val is int
            new_value = int(v)
            vc_dict[new_key] = new_value
        # get node and ensure it's int
        node_value = int(val.get("node", 0))
        # build final structure for this key
        serializable[key] = {
            "vc": vc_dict,
            "node": node_value
        }
    # cite: https://docs.python.org/3/library/json.html
    # it compact the cookies and encode it to bytes format
    raw = json.dumps(serializable, separators=(",", ":")).encode("utf-8")
    # Because the cookie contains some characters like {} not ideal, so change it to safer bytes using urlsafe_b64encode(), and cookie need to be string, so change to ascii characters, and since base63 use "=" at padding, which is redundant for storage, so remove it
    encoded = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    # path=/ is cookie attribute, means send this cookie to all paths on this server
    return f"{COOKIE_NAME}={encoded}; Path=/"

# Internal helpers
def choose_winner(current, incoming):
    """
    Return whichever entry is later in the total order.
    """
    if current is None:
        return incoming
    if entry_total_order_compare(incoming, current) > 0:
        return incoming
    return current

# ---------------------------------------------------------------------------
# Sync loop
# ---------------------------------------------------------------------------
unreachable_peers = set()
view_received = False
sync_event = threading.Event()
 
def sync_to_peer(peer, payload, keys_to_sync, snapshot_vcs):
    try:
        print(f"SYNC ATTEMPT -> {peer['address']}", file=sys.stderr, flush=True)
        r = requests.put(
            f"http://{peer['address']}/internal/sync",
            json=payload,
            timeout=(0.2, N)
        )
        if r.status_code == 200:
            print(f"SYNC OK -> {peer['address']}", file=sys.stderr, flush=True)
            return True
    except Exception as e:
        print(f"SYNC FAILED -> {peer['address']}: {e}", file=sys.stderr, flush=True)
    return False
 
def sync_loop():
    global unreachable_peers
    while True:
        sync_event.wait(timeout=min(N, 0.5))
        sync_event.clear()
        if not view_received:
            continue
        with store_lock:
            now = time.time()
            if unreachable_peers:
                keys_to_sync = list(dirty_keys.keys())
            else:
                keys_to_sync = [k for k, t in dirty_keys.items() if now - t <= N * 2]
            if not keys_to_sync:
                continue
            current_peers = list(peers)
            payload = {}
            snapshot_vcs = {}
            for k in keys_to_sync:
                if k in store:
                    deps = {}
                    for dep_key, dep_entry in store[k].get("deps", {}).items():
                        deps[dep_key] = {
                            "vc": {str(nid): cnt for nid, cnt in dep_entry["vc"].items()},
                            "node": dep_entry["node"],
                        }
                    payload[k] = {
                        "value": store[k]["value"].decode("ascii"),
                        "vc": {str(nid): cnt for nid, cnt in store[k]["vc"].items()},
                        "node": store[k]["node"],
                        "deps": deps,
                    }
                    snapshot_vcs[k] = dict(store[k]["vc"])
 
        new_unreachable = set()
        threads = []
        results = {}
 
        for peer in current_peers:
            if peer["id"] == NODE_ID:
                continue
            t = threading.Thread(
                target=lambda p=peer: results.__setitem__(
                    p["id"], sync_to_peer(p, payload, keys_to_sync, snapshot_vcs)
                ),
                daemon=True
            )
            t.start()
            threads.append((peer["id"], t))
 
        for peer_id, t in threads:
            t.join(timeout=0.5)  # hard 0.3s wall-clock timeout per peer
            if t.is_alive():
                print(f"SYNC TIMEOUT peer {peer_id}", file=sys.stderr, flush=True)
                new_unreachable.add(peer_id)
            elif not results.get(peer_id, False):
                new_unreachable.add(peer_id)
 
        unreachable_peers = new_unreachable
        if not unreachable_peers:
            with store_lock:
                for k in keys_to_sync:
                    if k in store and store[k]["vc"] == snapshot_vcs.get(k):
                        dirty_keys.pop(k, None)
        if unreachable_peers:
            sync_event.set()
 
# ---------------------------------------------------------------------------
# HTTP Handler
# ---------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):

    # GET /ping - amisha
    # PUT /view - darlene
    # PUT /data/key - jackson
    # Get /data/key - yuval

    """
    Reminder:
    Once you're done writing you part right tests for it.
    """

    def do_GET(self):
        if self.path == "/ping":
            self.send_response(200)
            self.end_headers()

        elif self.path.startswith("/data/"):
            key = self.path[len("/data/"):]
        
            # parse the client's causal context (the keys a client has witnnessed.)
            client_context = parse_cookie(self.headers)
        
            # look up a key from the client's context
            with store_lock:
                stored_entry = store.get(key, None)
        
            # check if convergence is violated by sending a 503 error code
            if should_503(client_context, key, stored_entry):
                self.send_response(503)
                self.end_headers()
                return
        
            # if the key is not found return 404 error
            if stored_entry is None:
                self.send_response(404)
                self.end_headers()
                return
        
            # update cookie with the new value stored under the key
            absorb(client_context, key, stored_entry)
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            self.wfile.write(stored_entry["value"])
    
    def do_PUT(self):
        global peers
        global my_counter
        global view_received
        if self.path == "/view":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
                new_peers = []
                for node in body.get("defaultShard", []):
                    node_id = int(node["id"])
                    port = node["address"].split(":")[1]
                    hostname = f"{CONTAINER_PREFIX}_node_{node_id}:{port}"
                    new_peers.append({
                        "address": hostname,
                        "id": node_id,
                    })
                with store_lock:
                    old_peer_ids = {p["id"] for p in peers}
                    new_peer_ids = {p["id"] for p in new_peers}
                    peers = new_peers
                    if new_peer_ids - old_peer_ids:
                        now = time.time()
                        for k in store.keys():
                            dirty_keys[k] = now
                        sync_event.set()
                view_received = True
                print(f"VIEW UPDATE: peers now = {peers}", file=sys.stderr, flush=True)
            except Exception:
                with store_lock:
                    peers = []
            self.send_response(200)
            self.end_headers()
            return
        elif self.path.startswith("/data/"): #if messege contains data
            # extract the key from the path
            key = self.path[len("/data/"):]
            if not KEY_RE.fullmatch(key):
                self.send_response(400)
                self.end_headers()
                return
            # get the length of the request body
            length = int(self.headers.get("Content-Length", "0"))
            # get the request body content
            value = self.rfile.read(length)

            try:
                value.decode("ascii")
            except UnicodeDecodeError:
                self.send_response(400)
                self.end_headers()
                return
            
            client_context = parse_cookie(self.headers)
            
            merged_vc = {}
            # merge the write history the client already seen into one vector clock with the new write
            for seen in client_context.values():
                merged_vc = vc_merge(merged_vc, seen.get("vc", {}))
            deps = expand_context(client_context)

            with store_lock:
                # Increase the write counter by 1
                my_counter += 1
                merged_vc[NODE_ID] = my_counter
                # build new entry for the key
                entry = {
                    "value": value,
                    "vc": merged_vc,
                    "node": NODE_ID,
                    "deps": deps,
                }
                # compare the new entry with the existed version in the store and store the newer version
                current = store.get(key)
                winner = choose_winner(current, entry)
                store[key] = winner
                # mark the key that later use for eventual consistency replication
                dirty_keys[key] = time.time()
                # update the client's context for the key
                merge_context_entry(client_context, key, {"vc": winner["vc"], "node": winner["node"]})
            sync_event.set()
            # send the updated cookie back to the client
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            return
        elif self.path == "/internal/sync":
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length))
            needs_sync = False
            with store_lock:
                for key, entry in payload.items():
                    incoming = {
                        "value": entry["value"].encode("ascii"),
                        "vc": normalize_vc(entry["vc"]),
                        "node": int(entry["node"]),
                        "deps": {},
                    }
                    for dep_key, dep_entry in entry.get("deps", {}).items():
                        incoming["deps"][dep_key] = {
                            "vc": normalize_vc(dep_entry.get("vc", {})),
                            "node": int(dep_entry.get("node", 0)),
                        }
                    old = store.get(key)
                    winner = choose_winner(old, incoming)
                    store[key] = winner
                    my_counter = max(my_counter, incoming["vc"].get(NODE_ID, 0))
                    if winner is not old:
                        dirty_keys[key] = time.time()
                        needs_sync = True
            if needs_sync:
                sync_event.set()
            self.send_response(200)
            self.end_headers()
            return

        self.send_response(404)
        self.end_headers()

if __name__ == "__main__":
    threading.Thread(target=sync_loop, daemon=True).start()
    server = ThreadedHTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
 
