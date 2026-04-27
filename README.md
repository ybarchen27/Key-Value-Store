## Dependencies

1. Python 3
2. Docker

## How you did eventual consistency (syncing between your servers)
1. we set an environment variable N to control the timming of synchronization. it was used to determine the synchronization interval in between the servers.
2. we have a dirty_keys set that contained all the keys been modified and probably need to sync in the store.
3. We have a unreachable_peers set that contained all the servers are failed to sync during the synchronization
### The syncing process
1. During each write, we used dirty_keys set to stored the keys been modified
2. we have a synchronization loop will be happen in N seconds, which is an environment variable we set to control the timing for synchronization, and the loop will make updates to all replicas
3. if unreachable_peers is empty, meaning there is no failed sync server, then it will only sync those modified keys that stored in the dirty_keys, which is more efficient, no need to sync all the keys in the store every times during the synchronization.
4. If unreachable_peers is not empty, meaning there are failed sync servers exist, then it will sync all the keys that are in the store to ensure every replicas are updated.

## How you did causal convergence (which tiebreaking strategy, what you put in your cookie, etc)
1. we used vector clock to keep track the causal history of each client request. Each entry in the key-value store contained its values, vector clock like a record of causal history that can help us to figure out whether one write is happened before, after, equal or concurrent another write, and the node id, indicated which server created this write.
2. we created `vc_compare(vc1,vc2)` to compare two vector clocks. if each counter in vc1 less than or equal to vc2, then vc1 happened before vc2. vice versa, counters in vc2 less than or equal to vc1, then vc1 happened after vc2. If every counter are same in between the vc1 and vc2, they are equal. If any of the above conditions not met, they are happened concurrently.
3. we created `entry_total_order_compare(a,b)` to compare the new entry with the exisiting entry in our store, and using the helper function `vc_compare(vc1, vc2)` to figure out which newer version of entry that we should use. If two writes are concurrent, we break tie using the node id, which the id with larger values considered later happened.
4. we created the  `choose_winner(current,incoming)` that using the helper function that we created `entry_total_order_compare(a,b)` to make all the replicas choose the same winning version during writes and eventual consistent syncing. If the incoming version if later in the ordering, then it will get replace with the current version. Otherwise, current version remains the same.
5. In the cookie, we stored the key's vector clock and the node_id of the server. when the client makes another write, the server merge all the vector clocks from the cookie into the new write's vector clock. so the cookie will contained a complete causual history of what the client has already seen.

## Your server's architecture (what directories/files do what)

1. `server.py` — the main server file containing all key-value store logic including:
   - Vector clock helpers for tracking causal history
   - Cookie encoding/decoding for passing causal metadata to clients
   - HTTP request handlers for `/ping`, `/view`, `/data/{key}`
2. `Dockerfile` — packages and runs the server in an isolated container on port 8081

## How you tested your code (cite your classmates here if you used their tests!)
  1. `get_empty_key.py` - Send PUT a request with empty key and nonEmpty values and send a GET request with empty key and see if it returned the nonEmpty values.
  ### 'put_data_key.py'
  1.  `test_put_data_value_can_be_read_after_stored()` - Send PUT a request with non Empty key and nonEmpty values and send a GET request with Non empty key and see if it returned the nonEmpty values.
  2. `test_put_data_updates_cookie_for_multiple_writes_same_client()` - A client write to server a, then the client will receive a cookie sent from server a with causal history of a. The same client send that cookie when writing to the server b, the b vector clock should include the causal history from server a

## Which group members did what

### Jackson

1. make_cookie() function that writes the updated causal history into a cookie and sends it to the client
2. parse_cookie() function that read the causal history send from the client's request
3. normalize_vc() function that ensure the vector clock key and values are always int, because we used JSON to encode the cookie and JSON will made the key to be string type, which will caused the type mismatch for the int key as we initially stored in the store
4. entry_total_order_compare() function used to determine which version of the key win during the eventual consistency merge
5. The implementation of PUT /data/{key} endpoint
6. Testing for put/data/{key}, and some edge cases for the get endpoint

### Amisha

1. vc_merge() function that merges two vector clocks by doing a per element max of each node's counter, used during PUT requests to combine the client's causal history into the new write's vector clock
2. GET /ping endpoint that returns a 200 status code to confirm the server is alive and reachable

### Yuval

1. vc_compare() function that compares two vector clocks vc1 and vc2 and compares each key in the vector if vc1 is less then vc2 return 'before' if vc2 is less then vc1 return 'after' if vc1 and vc2 are the same return 'equal' else return 'concurrent'
2. implementation of GET /data/{key} updated to utilize 503 errors to check if convergence is violated and updated cookies. 

### Darlene
1. should_503
2. do_PUT /view endpoint
3. testing for PUT /view endpoint