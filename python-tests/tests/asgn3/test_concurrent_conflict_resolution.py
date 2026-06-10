import time
from concurrent.futures import ThreadPoolExecutor

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture, REQUEST_TIMEOUT_STATUS_CODE
from ...utils.util import Logger


def test_concurrent_conflict_resolution(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        fx.broadcast_view(conductor.get_view())
        client_a, client_b, client_c = fx.clients

        r = client_a.put("conflict", "baseline")
        assert r.status_code == 200, f"baseline PUT: expected 200, got {r.status_code}"

        # A's next write reaches C but cannot complete because B is isolated.
        conductor.partition([1], "isolated-b")

        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(
                client_a.put, "conflict", "old-primary-write", 5
            )
            time.sleep(1)

            # Promote B while A's write is still pending. C has now observed
            # the partial write from A and must accept B's acknowledged write.
            conductor.partition([1, 2], "new-view")
            view_bc = {
                "defaultShard": [
                    conductor.get_node(1).get_view(),
                    conductor.get_node(2).get_view(),
                ]
            }
            for client in (client_b, client_c):
                r = client.send_view(view_bc)
                assert r.status_code == 200, (
                    f"view {{B,C}} update: expected 200, got {r.status_code}"
                )

            r = client_b.put("conflict", "acknowledged-winner")
            assert r.status_code == 200, (
                f"new primary PUT: expected 200, got {r.status_code}"
            )

            old_result = pending.result()
            assert old_result.status_code == REQUEST_TIMEOUT_STATUS_CODE, (
                "old primary's incomplete PUT should time out, "
                f"got {old_result.status_code}"
            )

        # A direct singleton view proves C stored the winning value locally.
        node_c_only = {"defaultShard": [conductor.get_node(2).get_view()]}
        r = client_c.send_view(node_c_only)
        assert r.status_code == 200, (
            f"node C singleton view: expected 200, got {r.status_code}"
        )

        r = client_c.get("conflict")
        assert r.status_code == 200, (
            f"GET from conflict receiver: expected 200, got {r.status_code}"
        )
        assert r.text == "acknowledged-winner", (
            "last acknowledged write was lost during conflict resolution: "
            f"got {r.text!r}"
        )

        conductor.dump_all_container_logs(dir)
    return True, "ok"
