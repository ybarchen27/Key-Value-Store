from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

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

if __name__ == "__main__":
    # It lets the server handle multiple requests at once
    server = ThreadingHTTPServer(("0.0.0.0", 8081), Handler)
    server.serve_forever()
