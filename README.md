## 1. Dependencies

1. Python 3
2. Docker

## 2. How you got new nodes up to speed



## 3. How you chose which nodes to play which roles and what roles they played


## 4. Your server's architecture (what directories/files do what)

Our server lives in one file called `server.py`.

It has a few helpers. `primary_node()` picks the lowest-id node in the view. `is_primary()` checks if this node is the primary. `ping_node(address, timeout=0.3)` does a GET /ping liveness check with a 300ms timeout. `redirect_to_primary()` issues the 307 and returns a 503 instead if the primary is unreachable, or a 500 if no view has been received yet. `replicate_to_all()` sends out a write to every other node in the view. `send()` wraps urllib with a 2-second timeout.

The public endpoints are GET /ping, GET /data/{key}, PUT /data/{key}, and PUT /view.

There are also two internal endpoints. PUT /internal/replicate/{key} handles primary to backup replication. GET /internal/keys handles new-node state transfer.

The `Dockerfile` packages and runs the server on port 8081. Node identity comes from the `NODE_IDENTIFIER` environment variable.

## 5. how you tested your code (cite your classmates here if you used their tests!). Note that you do not need to describe every test, but you should provide a high-level overview of your testing strategy.

Our testing strategy was failure-mode driven. Instead of testing methods or endpoints one by one, we listed out the ways the system could break and wrote one test per failure mode. Each test sets up a clean cluster, causes exactly one fault, and checks both the immediate response and the recovered state, so if a test fails we know which subsystem to look at. We tested at the HTTP level rather than unit-testing internal functions, since the spec is written in terms of status codes and response bodies, and the bugs we actually cared about (hanging requests, wrong redirects, lost replication state) only show up across node boundaries.

We chose N = 3 seconds as the "timely response" bound, with a 5-second bound for view-change scenarios, and every fault test asserts a wall-clock bound (`elapsed < 3.0`, `elapsed < 5.0`). A correctness-only test would still pass if `ping_node` hung forever, so the timing bounds are how we catch missing timeouts. `test_view_ip_change.py` specifically covers the spec's stricter requirement that rebroadcasting a view with only IP changes completes within N seconds regardless of topology.

For coverage we tried to make sure every spec requirement had at least one test that would fail if you removed that requirement, and that every fault tool the conductor gives us (`crash_machine`, `partition_nodes`, `send_view`, `broadcast_view`) showed up in at least one test.

## 6. Which group members did what

### Jackson

1. put/data/{key} api
2. is_primary_for(): to check if the server is the primary replica of for this specific shard
3. am_in_shard(): to check if the server belong to the specific shard.
4. primary_node_for(): it chooses the replicas that has smallest id as primary replica
5. hash_int(): it convert the key and virtual node into the numeric format for hash ring
6. shard_for_key(): it determine the shards that belong to the specific key

### Amisha

1. get /ping api
2. ping_node() - helper function that sends a single liveness check to a peer node and returns True
   if it responds 200 within the timeout, False otherwise
3. wrote tests for get /ping and ping_node()

### Yuval

1. get/data/{key} api
2. wrote tests testing for consistency and fault tolernece
3. did some bug fixes for helper functions like replicate_to_all and apply_view_changes

### Darlene

1. PUT /view endpoint so the server reads the JSON request body and saves the current replica view.
2. Added error handling for malformed view requests.
3. Wrote tests for the /view endpoint, including malformed views and primary changes after a view update.
4. Added locking around writes and shared state to preserve write ordering and reduce race conditions.

## 7. No more than one paragraph on how your group used LLMs to complete the assignment

We prompted the LLM with our own interpretation of the spec and used it to help generate tests and debug failures. We reviewed everything before committing and caught several errors . For example, generated tests that asserted incorrect status codes, or helper code missing timeouts that would have caused hangs under partition. We did not use it to write the core server logic or the README.
