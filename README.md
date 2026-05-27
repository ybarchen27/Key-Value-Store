## 1. Dependencies

1. Python 3
2. Docker

## 2. How you got new nodes up to speed

When a new view arrives (`PUT /view`), a node that currently has an empty store pulls state from a peer rather than waiting for the primary to push it. Specifically, the receiving node iterates through the other nodes in the new view and sends `GET /internal/keys` to each one until it gets a successful response, then loads every key-value pair from the JSON payload into its local store. The first peer to respond wins and the loop breaks on success. This means newly added nodes catch up by pulling on view change, not by the primary pushing on join. Because state transfer happens inside the `PUT /view` handler before the node responds 200, this satisfies the spec's requirement that a client broadcasting a new view can wait on the `PUT /view` 200 ack to know the new node is ready to serve requests. Writes that arrive at the primary once the view change completes are replicated to the new node via `PUT /internal/replicate/{key}`.

## 3. How you chose which nodes to play which roles and what roles they played

We used a primary/backup replication protocol. The primary is chosen deterministically as the node with the smallest integer `id` in the current view's `defaultShard`, computed locally by every node via `min(view, key=lambda n: n["id"])`. Every node agrees on the primary without any election traffic.

The primary handles all client reads and writes, defines the global write order, and replicates every write to the backups via `PUT /internal/replicate/{key}` before acknowledging the client with 200. This gives us strong consistency: every read and write is serialized through a single primary, and writes are durable on all reachable backups before the client sees a 200.

Backups reject direct client traffic. If the primary is reachable, the backup responds 307 with a `Location` header pointing at the primary, so the client retries against the right node. If `ping_node` shows the primary is unreachable, the backup responds 503 instead of 307 (sending the client to a dead node would just produce a hang). The spec does not enumerate 503, but it explicitly permits taking arbitrarily long under partition or crash; we chose 503 to surface the failure mode to the client rather than hang. Backups also accept replicated writes from the primary and serve `GET /internal/keys` to bring newly joining nodes up to speed.

Unreachable backups are treated as crashed by the primary. Any writes they missed are forgotten and the missing node re-syncs on the next view change via the pull-based `GET /internal/keys` path.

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
2. put/internal/replicate/{key} api
3. send() - helper function that build send object and send operation to other servers
4. primary_node() - helper function used to decide the primary node for operation
5. is_primary() - used to check if this node is primary or not
6. redirect_to_primary() - used to redirect the request from backup node to primary node
7. replicate_to_all() - every backup node get a copy of write from the primary node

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
