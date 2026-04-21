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
    Compare two vector clocks a and b.
    Returns 'before', 'after', 'equal', or 'concurrent'.
    """

# ---------------------------------------------------------------------------
# Cookie helpers
# ---------------------------------------------------------------------------
 
def parse_cookie(headers):
    """
    Parse the Cookie header from an incoming request.
    Returns the client's causal context as a dict:
      {key: {"vc": {node_id(int): counter}, "node": node_id(int)}}
    Returns {} if no cookie or cookie is malformed.
    """

def make_cookie(context):
    """
    Encode a causal context dict into a Set-Cookie header value string.
    context: {key: {"vc": {node_id: counter}, "node": node_id}}
    """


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

if __name__ == "__main__":
    server = HTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
