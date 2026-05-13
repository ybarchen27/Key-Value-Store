## 1. Dependencies

1. Python 3
2. Docker

## 2. How you got new nodes up to speed

1.

## 3. How you chose which nodes to play which roles and what roles they played

1.

## 4. Your server's architecture (what directories/files do what)

1. `server.py` —
2. `Dockerfile` — packages and runs the server in an isolated container on port 8081

## 5. how you tested your code (cite your classmates here if you used their tests!). Note that you do not need to describe every test, but you should provide a high-level overview of your testing strategy.

## 6. Which group members did what

### Jackson

1. put/data/{key} api
2. put/data/internet/replicate/{key} api
3. send() - helper function that build send object and send operation to other servers
4. primary_node() - helper function used to decide the primary node for operation
5. is_primary() - used to check if this node is primary or not
6. redirect_to_primary() - used to redirect the request from backup node to primary node
7. replicate_to_all() - every backup node get a copy of write from the primary node

### Amisha

1. get /ping api
2. ping_node () - helper function that sends a single liveness check to a peer node and returns True
   if it responds 200 within the timeout, False otherwise

### Yuval

1.

### Darlene

1. PUT `/view` endpoint so the server reads the JSON request body and saves the current replica view.
2. Added error handling for malformed view requests.

## 7. No more than one paragraph on how your group used LLMs to complete the assignment
