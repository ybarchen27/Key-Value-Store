<<<<<<< HEAD
from http.server import HTTPServer, BaseHTTPRequestHandler
<<<<<<< HEAD
from http.cookies import SimpleCookie
import json
import os
import base64
import re
import threading
 
NODE_ID = int(os.environ.get("NODE_IDENTIFIER", 0))
N = int(os.environ.get("N", 5))
COOKIE_NAME = "causal-context"
KEY_RE = re.compile(r"^[0-9a-zA-Z-]{0,128}$")
# used to protect shared data, because our servers are multi-threaded, multiple requests might happen at once
store_lock = threading.Lock()
dirty_keys = set()
# store[key] = {"value": bytes, "vc": {node_id: counter}, "node": node_id}
store = {}
 
# Known peers from /view: [{"address": "ip:port", "id": node_id}, ...]
peers = []
 
# This node's current logical counter
my_counter = 0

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
    Darlene
    Returns True if we must return 503.
    Called during GET to check if our stored value is causally
    behind what the client has already seen.
    """
    seen_entry = client_context.get(key)
    if seen_entry is None:
        return False

    seen_vc = normalize_vc(seen_entry.get("vc", {}))

    # If the client has already observed some version of this key, replying
    # with "no value yet" would move the client backward in causal history.
    if stored_entry is None:
        return True

    stored_vc = normalize_vc(stored_entry.get("vc", {}))
    relation = vc_compare(stored_vc, seen_vc)

    # Returning an older version would violate causal consistency. Equal,
    # newer, or concurrent values are all allowed by the assignment spec.
    return relation == "before"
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
    # if concurrent, just tie-break by node_id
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
            out[key] = {
                "vc": normalize_vc(val.get("vc", {})),
                "node": int(val.get("node", 0)),
            }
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
            client_context[key] = {
                "vc": stored_entry["vc"], # the vector clock of the value
                "node": stored_entry["node"] #the server which wrote the value
            }
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            self.wfile.write(stored_entry["value"])
    
    def do_PUT(self):
        if self.path == "/view": #if messge is empty
            global peers
            global my_counter
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
                new_peers = []
                for node in body.get("defaultShard", []):
                    new_peers.append({
                        "address": node["address"],
                        "id": int(node["id"]),
                    })
                with store_lock:
                    peers = new_peers
            except Exception:
                with store_lock:
                    peers = []
            self.send_response(200) # just send a response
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
            
            with store_lock:
                # Increase the write counter by 1
                my_counter += 1

                merged_vc = {}
                # merge the write history the client already seen into one vector clock with the new write
                for seen in client_context.values():
                    merged_vc = vc_merge(merged_vc, seen.get("vc", {}))

                merged_vc[NODE_ID] = my_counter
                # build new entry for the key
                entry = {
                    "value": value,
                    "vc": merged_vc,
                    "node": NODE_ID,
                }
                # compare the new entry with the existed version in the store and store the newer version
                current = store.get(key)
                winner = choose_winner(current, entry)
                store[key] = winner
                # mark the key that later use for eventual consistency replication
                dirty_keys.add(key)
                # update the client's context for the key
                client_context[key] = {
                    "vc": dict(winner["vc"]),
                    "node": winner["node"],
                }
            # send the updated cookie back to the client
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            return

        self.send_response(404)
        self.end_headers()
=======

store = {} # A global dictionary to store key-value pairs

class Handler(BaseHTTPRequestHandler):
    
    def do_GET(self):
        if self.path == "/ping": #if messge is empty
            self.send_response(200) # just send a response
            self.end_headers()
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):] #get key from data
            if key not in store: 
                self.send_response(404) #return 404 error
                self.end_headers()
            else:
                self.send_response(200) #return regular reponse
                self.end_headers()
                value = store[key]
                self.wfile.write(value)
    
    def do_PUT(self):
        if self.path == "/view": #if messge is empty
            self.send_response(200) # just send a response
            self.end_headers()
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):] #get key from data
            length = int(self.headers.get("Content-Length", 0)) #get length of value
            value = self.rfile.read(length) #read the value
            store[key] = value #store value with key
            self.send_response(200) #regular response
            self.end_headers()
>>>>>>> bd4ba68 (add server, dockerfile, and tests)

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
=======
from http.server import HTTPServer, BaseHTTPRequestHandler
from http.cookies import SimpleCookie
import json
import os
import base64
import re
import threading
 
NODE_ID = int(os.environ.get("NODE_IDENTIFIER", 0))
N = int(os.environ.get("N", 5))
COOKIE_NAME = "causal-context"
KEY_RE = re.compile(r"^[0-9a-zA-Z-]{0,128}$")
# used to protect shared data, because our servers are multi-threaded, multiple requests might happen at once
store_lock = threading.Lock()
dirty_keys = set()
# store[key] = {"value": bytes, "vc": {node_id: counter}, "node": node_id}
store = {}
 
# Known peers from /view: [{"address": "ip:port", "id": node_id}, ...]
peers = []
 
# This node's current logical counter
my_counter = 0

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
    Darlene
    Returns True if we must return 503.
    Called during GET to check if our stored value is causally
    behind what the client has already seen.
    """
    seen_entry = client_context.get(key)
    if seen_entry is None:
        return False

    seen_vc = normalize_vc(seen_entry.get("vc", {}))

    # If the client has already observed some version of this key, replying
    # with "no value yet" would move the client backward in causal history.
    if stored_entry is None:
        return True

    stored_vc = normalize_vc(stored_entry.get("vc", {}))
    relation = vc_compare(stored_vc, seen_vc)

    # Returning an older version would violate causal consistency. Equal,
    # newer, or concurrent values are all allowed by the assignment spec.
    return relation == "before"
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
    # if concurrent, just tie-break by node_id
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
            out[key] = {
                "vc": normalize_vc(val.get("vc", {})),
                "node": int(val.get("node", 0)),
            }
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
            client_context[key] = {
                "vc": stored_entry["vc"], # the vector clock of the value
                "node": stored_entry["node"] #the server which wrote the value
            }
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            self.wfile.write(stored_entry["value"])
    
    def do_PUT(self):
        if self.path == "/view": #if messge is empty
            global peers
            global my_counter
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)

            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
                new_peers = []
                for node in body.get("defaultShard", []):
                    new_peers.append({
                        "address": node["address"],
                        "id": int(node["id"]),
                    })
                with store_lock:
                    peers = new_peers
            except Exception:
                with store_lock:
                    peers = []
            self.send_response(200) # just send a response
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
            
            with store_lock:
                # Increase the write counter by 1
                my_counter += 1

                merged_vc = {}
                # merge the write history the client already seen into one vector clock with the new write
                for seen in client_context.values():
                    merged_vc = vc_merge(merged_vc, seen.get("vc", {}))

                merged_vc[NODE_ID] = my_counter
                # build new entry for the key
                entry = {
                    "value": value,
                    "vc": merged_vc,
                    "node": NODE_ID,
                }
                # compare the new entry with the existed version in the store and store the newer version
                current = store.get(key)
                winner = choose_winner(current, entry)
                store[key] = winner
                # mark the key that later use for eventual consistency replication
                dirty_keys.add(key)
                # update the client's context for the key
                client_context[key] = {
                    "vc": dict(winner["vc"]),
                    "node": winner["node"],
                }
            # send the updated cookie back to the client
            self.send_response(200)
            self.send_header("Set-Cookie", make_cookie(client_context))
            self.end_headers()
            return

        self.send_response(404)
        self.end_headers()

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
>>>>>>> 25f8bf96799122e7307efb8bdcebc99276694951
