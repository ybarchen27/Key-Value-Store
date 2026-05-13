
import time
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_ping_node_detects_dead_primary(conductor: ClusterConductor, dir, log: Logger):
    """
    Tests the ping_node helper through redirect_to_primary

    When a backup receives a write/read and the primary is crashed, the
    server calls ping_node(primary) inside redirect_to_primary. If
    ping_node hangs or wrongly returns True for a dead node, the backup
    will either block past the timeout or send a 307 to a dead node.

    Note: Crash the primary without rebroadcasting the view, so the
    backup still believes the dead node is primary just to check ping_node's 
    liveness fallback.
    """
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]
        backup_client = fx.clients[1]

        # establish a value so GET has something to look for
        r = primary_client.put("k", "v0")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"

        # crash primary, and no broadcast of a new view
        conductor.crash_machine(0)

        # PUT to backup: must 503 quickly, not hang, not 307
        start = time.time()
        r = backup_client.put("k", "v1")
        elapsed = time.time() - start

        assert elapsed < 3.0, f"backup hung for {elapsed:.2f}s on PUT, ping_node not timing out"
        assert r.status_code == 503, (
            f"expected 503 when primary is dead, got {r.status_code} "
            f"307 means the backup didn't notice the primary was dead"
        )

        # GET to backup: same expectation
        start = time.time()
        r = backup_client.get("k")
        elapsed = time.time() - start

        assert elapsed < 3.0, f"backup hung for {elapsed:.2f}s on GET"
        assert r.status_code == 503, f"expected 503 on GET when primary dead, got {r.status_code}"

        conductor.dump_all_container_logs(dir)

    return True, "ok"