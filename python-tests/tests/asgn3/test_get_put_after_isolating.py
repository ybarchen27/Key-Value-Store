from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.redirect_client import RedirectAwareClient
from ...utils.util import Logger


def test_get_put_after_isolating(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        clients = [RedirectAwareClient(c.base_url, conductor) for c in fx.clients]
        fx.broadcast_view(conductor.get_view())

        r = clients[0].put("before", "old-primary")
        assert r.status_code == 200, f"initial PUT: expected 200, got {r.status_code}"

        # Isolate the old primary, then exclude it from the surviving view.
        conductor.partition([0], "isolated")
        surviving_view = {
            "defaultShard": [
                conductor.get_node(1).get_view(),
                conductor.get_node(2).get_view(),
            ]
        }
        for i in (1, 2):
            r = fx.clients[i].send_view(surviving_view)
            assert r.status_code == 200, (
                f"node {i} view update: expected 200, got {r.status_code}"
            )

        for i in (1, 2):
            r = clients[i].get("before")
            assert r.status_code == 200, (
                f"GET existing key from node {i}: expected 200, got {r.status_code}"
            )
            assert r.text == "old-primary", (
                f"GET existing key from node {i}: got {r.text!r}"
            )

        # Send through node 2 to exercise redirecting to the promoted primary.
        r = clients[2].put("after", "new-primary", timeout=5)
        assert r.status_code == 200, (
            f"PUT after isolating old primary: expected 200, got {r.status_code}"
        )

        for i in (1, 2):
            r = clients[i].get("after")
            assert r.status_code == 200, (
                f"GET new key from node {i}: expected 200, got {r.status_code}"
            )
            assert r.text == "new-primary", (
                f"GET new key from node {i}: got {r.text!r}"
            )

        conductor.dump_all_container_logs(dir)
    return True, "ok"
