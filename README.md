## Dependencies

1. Python 3
2. Docker

## How you did eventual consistency (syncing between your servers)

1. We set an environment variable N to control the timming of synchronization. N is the maximum amount of seconds the server waits before trying to sync again when there are no new writes.
2. We have a dirty_keys set that contained all the keys been modified and probably need to sync in the store.
3. We have a unreachable_peers set that contained all the servers are failed to sync during the synchronization


### The syncing process

1. During each write, we used dirty_keys set to stored the keys been modified
2. We have a synchronization loop that waits for either a new write event or a timeout based on N. If a PUT happens, the server marks that key dirty and wakes the sync loop early. If no PUT happens, the loop still wakes up after at most N seconds and checks if there are dirty keys to send.
3. The sync loop sends the dirty keys to all replicas in the current view. This means the server does not resend the whole key-value store every time. It only sends the keys that changed recently and still need to be propagated.
4. If unreachable_peers is empty, meaning there is no failed sync server, then it only needs to keep syncing the dirty keys from recent writes.
5. If unreachable_peers is not empty, meaning there are failed sync servers exist, then the server keeps retrying the dirty keys until the failed peers can receive the updates. Once the partition is healed and there are no new PUT requests, all reachable replicas should have the same values within N seconds.

## How you did causal convergence (which tiebreaking strategy, what you put in your cookie, etc)

1. We used vector clock to keep track the causal history of each client request. Each entry in the key-value store contained its values, vector clock like a record of causal history that can help us to figure out whether one write is happened before, after, equal or concurrent another write, and the node id, indicated which server created this write.
2. We created vc_compare(vc1,vc2) to compare two vector clocks. if each counter in vc1 less than or equal to vc2, then vc1 happened before vc2. vice versa, counters in vc2 less than or equal to vc1, then vc1 happened after vc2. If every counter are same in between the vc1 and vc2, they are equal. If any of the above conditions not met, they are happened concurrently.
3. We created entry_total_order_compare(a,b) to compare the new entry with the exisiting entry in our store, and using the helper function vc_compare(vc1, vc2) to figure out which newer version of entry that we should use. If two writes are concurrent, we break tie using the node id, which the id with larger values considered later happened.
4. We created the choose_winner(current,incoming) that using the helper function that we created entry_total_order_compare(a,b) to make all the replicas choose the same winning version during writes and eventual consistent syncing. If the incoming version if later in the ordering, then it will get replace with the current version. Otherwise, current version remains the same.
5. In the cookie, we stored the key's vector clock and the node_id of the server. We also stored dependency information for values that were caused by earlier reads or writes. This lets a later server know not only the value the client directly saw, but also the previous keys that value depended on.
6. When the client makes another write, the server merge all the vector clocks from the cookie into the new write's vector clock. so the cookie will contained a complete causual history of what the client has already seen.

### explain how causal history is checked on GETs
When the client send the GET requst, the server will parse the cookie to check the causal history stored inside the values. The server expands the causal history from the cookie, including dependency information. For example, if Carol has seen Bob's value, and Bob's value depended on Alice's value, then Carol's cookie tells the server that Alice's key is also part of the history. When GET asks for a key, the server checks if that key is in the client's causal history. If the key is in the history but this replica does not have the key yet, the server returns 503. If this replica has the key, the server compares the local version with the version from the client's causal history. If the local version is older than what the client already saw or depends on, returning it would move the client backward, so the server returns 503. We return 200 with the values associated with the key if returning the value does not violate causal convergence. We return 404 if the key truly not exist in the key/value store and doesn't violate the causal relationship.

### explain why including the causal history in client's cookie in PUTs upholds causal convergence
When a client perform a PUT request, the server will merge all the vector clocks from the request's cookie into the new write's vector clock to ensure the new write was causally depend on the previous writes and reads. This matches the assignment's happens-before rules. If a client does PUT x before PUT y, then x happened before y. If a client does GET x and then PUT y, then the value returned by GET x happened before y. Without the merging of the new and old vector clock, a new write in the replica might not see any previous dependent write that will break the causal consistency. The cookie also carries dependencies forward, so if another client later reads this new value, that client will also learn the history that came before it. Then if the client asks another replica for one of those earlier keys and that replica is missing it or has an older version, the replica can correctly return 503. To maintain a correct causal relationnship record in the cookie that allow the later Gets request to enforce the correct ordering and detect the violation of causal consistency and do the causal convergence.

## Your server's architecture (what directories/files do what)

1. `server.py` — the main server file containing all key-value store logic including:
   - Vector clock helpers for tracking causal history
   - Cookie encoding/decoding for passing causal metadata to clients
   - HTTP request handlers for `/ping`, `/view`, `/data/{key}`
2. `Dockerfile` — packages and runs the server in an isolated container on port 8081

## How you tested your code (cite your classmates here if you used their tests!)

### 'test_vc_compare.py'

1. `test_vc_compare()` - Tests vc_compare() by running it through 8 cases and aserting if it returns the correct response (before, after, equal, concurrent) depdniong on the keys later tests have missing keys which expect vc_compare to regard as 0

### 'test_view.py'

1. `test_put_view_returns_200()` sends a PUT /view and asserts the response is 200
2. `test_put_view_returns_empty_body()` sends a PUT /view and asserts the response body is empty
3. `test_put_view_accepts_empty_default_shard()` sends a PUT /view with an empty node and asserts the response is 200
4. `test_put_view_accepts_multiple_nodes()` sends a PUT /view with 3 nodes and asserts the response is 200
5. `test_put_view_accepts_replacing_previous_view()` sends two PUT /view and asserts the response is 200 in order to confirm a PUT /view can be replaced with another

### 'causal_chain_three_clients.py'

1. `causal_chain_three_clients()` similar test to bob_smells.py alices write x to node 0 bob reads and writes y to node 1 than carol than gets y from node 1 asking for x in the pracosses since the two node are partintion she gets a 503 error and a 200 status code when the nodes are synced

### 'concurrent_writes_converge.py'

1. `concurrent_writes_converge()` asserts the tiebreaking logic produces consistents results by partitioning boths node, writing the key to each node concurrently, syncing them then return the values.

### 'eventual_consistency_basic.py'

1. tests eventual consistency by asserting sync works between nodes (a key is written to node 0 and after N seconds the key should be in node 1)

### 'get_status_code"

1. `get_200_returns_value()` inserts a value with a PUT and then returns it with a GET asserting it return with a 200 status code
2. `get_200_sets_cookie()`inserts a value with a PUT and then returns it with a GET asserting the response includes a Set-Cookie header
3. `get_404()` obtains a key which was never written with a GET and asserts the reponse is an empty body with a 404 error code
4. `get_503_store_behind()` Asserts returning older values violates causlity 'version 1' of a key is written to node 0 1, client learns of 'version 1' from node 0 node 0 is then partioned key is updated only in node 0 via 'version 2' clients learns of 'version 2' from node 0 then reads older 'version 1' key from node 1 which gets him a 503 error code since 'version 1' is outade compared to 'version 2'
5. `get_503_store_empty()` Tests for 503 error node 0 is partitioned key is written to node, cleints learns of the key and then ask node 1 for the same key which give a 503 error code since the key exsits node 1 just doesn't have accses to it
6. `get_503_then_200_after_sync()` Test casulity after sync node 1 and 0 are partioned a key is written to node 0 and the client learns of it than asking node 1 for the same key (503 error) then the partition is healed via sync the client asks again for the same key from node 1 and gets the correct value with a 200 status code

### 'get_ping.py'

1. `get_ping()` - Broadcasts a view to a single node, sends a GET /ping, and asserts the response is a 200 status code with an empty body
2. `get_ping_before_view()` - Sends a GET /ping to a node that has not yet received a view broadcast, asserting it still returns 200 with an empty body. Ping acts like the readiness signal, so it has to work before the view is set, otherwise clients could never confirm a node is ready to receive the view
3. `get_ping_all_nodes()` - Spins up a 4-node cluster, broadcasts the view, and asserts every replica independently returns 200 with an empty body to GET /ping
4. `get_ping_within_n_seconds()` - Sends a GET /ping and times the response, asserting it returns 200 with an empty body within N seconds
5. `get_ping_concurrent()` - Produces 25 threads that simultaneously do GET /ping on a single node, asserting all 25 responses are 200 with empty bodies
6. `get_ping_after_view_change()` - Broadcast the view, then ping every replica, and assert each returns 200 with an empty body, asserting all nodes are ready after a view change

### 'get_empty_key.py'

1. `test_put_then_get_empty_key_returns_value()` - Send PUT a request with empty key and nonEmpty values and send a GET request with empty key and see if it returned the nonEmpty values.

### 'put_data_key.py'

1. `test_put_data_value_can_be_read_after_stored()` - Send PUT a request with non Empty key and nonEmpty values and send a GET request with Non empty key and see if it returned the nonEmpty values.
2. `test_put_data_updates_cookie_for_multiple_writes_same_client()` - A client write to server a, then the client will receive a cookie sent from server a with causal history of a. The same client send that cookie when writing to the server b, the b vector clock should include the causal history from server a

### 'cookie_stress.py'

1. `cookie_stress()` checks if the coockies adhears by the 4096 byte limit stated in specification

### 'should_503_test.py'

1. `should_503_test()` checks if casual dpependices are maintianed across mutliple writes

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
3. Implemented testing thoroughly for all cases for the GET /ping endpoint

### Yuval

1. vc_compare() function that compares two vector clocks vc1 and vc2 and compares each key in the vector if vc1 is less then vc2 return 'before' if vc2 is less then vc1 return 'after' if vc1 and vc2 are the same return 'equal' else return 'concurrent'
2. implementation of GET /data/{key} updated to utilize 503 errors to check if convergence is violated and updated cookies.
3. Implementation of tests of GET and the vc_compare()
4. Implementation of the absorb function which takes a set of all keys the occured before a value is read ands adds them to a clients context

### Darlene

1. Implemented should_503() to decide when GET /data/{key} must return a 503 error if replying with the local value would send the client backward in causal history.
2. Implemented the PUT /view endpoint so each replica stores the defaultShard membership it receives and acknowledges the view with a 200 status code and empty body.
3. Wrote tests for the PUT /view endpoint, including status-code and empty-body checks along with edge cases such as an empty shard, multiple nodes, and replacing a previous view.
