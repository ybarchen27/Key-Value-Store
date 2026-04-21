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
 
def vc_compare(a, b):
    """
    Yuval Bar-Chen
    Compare two vector clocks a and b.
    Returns 'before', 'after', 'equal', or 'concurrent'.
    """
    pass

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

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
