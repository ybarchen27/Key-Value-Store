## 1. Dependencies

1. Python 3
2. Docker

## 2. How you got new nodes up to speed

When a new node joins the view, every node in the cluster figures out which keys still belong to it using consistent hashing on the new shard map. Each node looks at the keys it currently has and checks which ones still belong to its shard; the rest get dropped because another shard owns them now.

To actually move the keys around, every node asks every other node for the keys they have using the /internal/keys endpoint and combines all the answers together. Then each node filters this combined set so it only keeps the keys that belong to its own shard. This way, even if a backup gets the view change before the primary in its shard, both end up with the same keys, because they both ask the same nodes and filter keys the same way.

We can rely on this approach because the assignment guarantees there are no network partitions during a view change that changes shard membership, so every node can actually reach every other node to ask for its keys.

## 3. How you chose which keys map to which shards

We hash each key and look up its owning shard on a consistent hashing ring. The shard that owns a key is whichever shard has the closest position on the ring going clockwise from the key's hash. If the key's hash is bigger than every shard position, we wrap around and pick the first shard on the ring. Every node in the cluster maps a given key to the same shard as long as they have the same shard map, since the ring is built the same way everywhere.

## 4. Consistent hashing implementation

1. We use MD5 (from Python's hashlib) as our hash function for both keys and shard positions, because it's deterministic and spreads values evenly.
2. Each shard gets placed at 100 different positions on the ring. We calculate these by hashing the shard id together with a number from 0 to 99, so for shard A the positions come from hashing "shardA:0", "shardA:1", all the way up to "shardA:99". Using 100 positions per shard instead of just one keeps the keys spread evenly across shards, since a shard with only one position could end up owning a really big or really small slice of the ring by chance.
3. To find which shard owns a key, we hash the key with MD5 and go through the sorted list of ring positions until we find the first one that is greater than or equal to the key's hash. We rebuild the sorted ring every time we look up a key.
4. When a shard is added or removed, only the keys near that shard's positions need to move. Almost every other key stays where it was. This is why our efficient rekey test only sees about 20% of keys move when going from 4 shards to 5, instead of nearly all of them moving like a simple rehash would.

## 5. Your server's architecture (what directories/files do what)

1. `server.py` — the main server file containing all key-value store logic including:

   Helper functions:
   1. Consistent hashing to assign positions for shards and look up the owning shard for a key
   2. Determine the primary node of a given shard
   3. Identify which shard the current node belongs to
   4. Primary/backup replication
   5. Ping helper to check if another node is alive
   6. Redirect requests to the primary node when they hit a backup, or to another shard's primary when they hit the wrong shard

   HTTP request handlers for /ping, /view, /data/{key}, /internal/keys, /internal/replicate/{key}

2. `Dockerfile` — packages and runs the server in an isolated container on port 8081

## 6. How you tested your code (cite your classmates here if you used their tests!). Note that you do not need to describe every test, but you should provide a high-level overview of your testing strategy.

Instead of only testing each endpoint in isolation, we tested the ways the distributed system can break. Below are the ways we tested core behavior as well as any edge cases.

1. Shard routing: keys sent to the wrong shard should return 307 redirects to the owning shard, for both GET and PUT.
2. Shard distribution: keys should spread across multiple shards, not all land on one node.
3. Within-shard replication: backups should receive writes synchronously, meaning the value is there as soon as the primary returns 200. A backup should also be able to take over after the primary crashes.
4. Shard isolation: a crash or partition in one shard should not block reads or writes in another shard.
5. View changes and rekeying: after a shard is added or removed, keys should move according to consistent hashing, and the new or surviving shards should end up with the right keys.
6. Efficient rekeying in both directions: adding a shard (4 to 5) or removing one (5 to 4) should only move about 20% of keys, not reshuffle everything.
7. Failure handling: a crashed or partitioned backup should not make future writes hang forever, and a stuck replication should not block other writes from going through.
8. Node onboarding: a fresh node added to an existing shard through a view change should receive that shard's existing keys.
9. Node migration: a node that changes which shard it belongs to should drop the keys it no longer owns and redirect requests for them.
10. Edge cases: missing keys sent to the wrong shard should redirect before deciding 404, old owners should not serve stale moved keys after rekeying, and a PUT to /data before any view is installed should return 500.

## 7. Which group members did what

### Jackson

1. put/data/{key} api
2. put/data/internal/replicate/{key} api
3. Tests for put/data/{key}

### Amisha

1. get /ping api
2. Wrote drain_body() helper function for the get api
3. Wrote tests for efficient rekey on shard removal, node moves between shards, replication being synchronous, and new node onboarding

### Yuval

1. get/data/{key} api
2. Wrote tests testing for consistency and fault tolerance
3. Did some bug fixes for helper functions like replicate_to_all and apply_view_changes

### Darlene

1. Updated /view to support sharded views, collect keys during view changes, and keep only keys owned by the node's current shard.
2. Improved shard failure handling so writes do not hang forever when a backup replica is crashed or partitioned.
3. Added edge-case tests for wrong-shard redirects, missing keys, rekeying after view changes, and writes before a view is installed.

## 8. No more than one paragraph on how your group used LLMs to complete the assignment

We used LLMs to help generate tests and debug code, prompting it with our own interpretation of the spec. We reviewed everything the LLM produced because it is very likely that it can make mistakes.
