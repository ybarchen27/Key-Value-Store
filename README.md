## Dependencies

1. Python 3
2. Docker

## How you did eventual consistency (syncing between your servers)

## How you did causal convergence (which tiebreaking strategy, what you put in your cookie, etc)

## Your server's architecture (what directories/files do what)

1. `server.py` — the main server file containing all key-value store logic including:
   - Vector clock helpers for tracking causal history
   - Cookie encoding/decoding for passing causal metadata to clients
   - HTTP request handlers for `/ping`, `/view`, `/data/{key}`
2. `Dockerfile` — packages and runs the server in an isolated container on port 8081

## How you tested your code (cite your classmates here if you used their tests!)

## Which group members did what

### Jackson

1. make_cookie() function that writes the updated causal history into a cookie and sends it to the client
2. parse_cookie() function that read the causal history send from the client's request
3. normalize_vc() function that ensure the vector clock key and values are always int, because we used JSON to encode the cookie and JSON will made the key to be string type, which will caused the type mismatch for the int key as we initially stored in the store
4. entry_total_order_compare() function used to determine which version of the key win during the eventual consistency merge
5. The implementation of PUT /data/{key} endpoint

### Amisha

1. vc_merge() function that merges two vector clocks by doing a per element max of each node's counter, used during PUT requests to combine the client's causal history into the new write's vector clock
2. GET /ping endpoint that returns a 200 status code to confirm the server is alive and reachable

### Yuval

1. vc_compare() function that compares two vector clocks vc1 and vc2 and compares each key in the vector if vc1 is less then vc2 return 'before' if vc2 is less then vc1 return 'after' if vc1 and vc2 are the same return 'equal' else return 'concurrent'
2. implementation of GET /data/{key} updated to utilize 503 errors to check if convergence is violated and updated cookies. 

### Darlene
