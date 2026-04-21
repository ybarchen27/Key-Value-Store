from http.server import HTTPServer, BaseHTTPRequestHandler
from http.cookies import SimpleCookie
import json
import os
 
NODE_ID = int(os.environ.get("NODE_IDENTIFIER", 0))
N = int(os.environ.get("N", 5))
 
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
    if vc1 == vc2:
        return 'equal'
    
    keys = set(vc1) | set(vc2)  # a union of all keys from vector clock 1 and 2 for iteration

    #checks if the the values of  vector clock 1 are smaller or bigger than vector clock 2
    vc1_leq_vc2 = all(vc1.get(k, 0) <= vc2.get(k, 0) for k in keys) 
    vc2_leq_vc1 = all(vc2.get(k, 0) <= vc1.get(k, 0) for k in keys)

    if vc1_leq_vc2:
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
    pass
 
 
def should_503(client_context, key, stored_entry):
    """
    Darlene
    Returns True if we must return 503.
    Called during GET to check if our stored value is causally
    behind what the client has already seen.
    """
    pass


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
    pass

def make_cookie(context):
    """
    Jackson
    Encode a causal context dict into a Set-Cookie header value string.
    context: {key: {"vc": {node_id: counter}, "node": node_id}}
    """
    pass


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
            self.send_response(200) # just send a response
            self.end_headers()
        elif self.path.startswith("/data/"): #if messege contains data
            key = self.path[len("/data/"):] #get key from data
            length = int(self.headers.get("Content-Length", 0)) #get length of value
            value = self.rfile.read(length) #read the value
            store[key] = value #store value with key
            self.send_response(200) #regular response
            self.end_headers()

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
