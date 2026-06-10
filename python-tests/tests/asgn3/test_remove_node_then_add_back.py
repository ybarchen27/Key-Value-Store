from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.redirect_client import RedirectAwareClient
from ...utils.util import Logger


def test_remove_node_then_add_back(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        clients = [RedirectAwareClient(c.base_url, conductor) for c in fx.clients]
        fx.broadcast_view(conductor.get_view())

        r = clients[0].put("before-removal", "present-everywhere")
        assert r.status_code == 200, f"initial PUT: expected 200, got {r.status_code}"

        # Remove node 2 from the network and from the installed view.
        conductor.partition([2], "removed")
        two_node_view = {
            "defaultShard": [
                conductor.get_node(0).get_view(),
                conductor.get_node(1).get_view(),
            ]
        }
        for i in (0, 1):
            r = fx.clients[i].send_view(two_node_view)
            assert r.status_code == 200, (
                f"node {i} removal view: expected 200, got {r.status_code}"
            )

        r = clients[0].put("while-removed", "missed-by-node-2")
        assert r.status_code == 200, (
            f"PUT while node 2 removed: expected 200, got {r.status_code}"
        )

        # Re-add the same node and require it to catch up.
        conductor.partition([0, 1, 2], None)
        fx.broadcast_view(conductor.get_view())

        r = clients[0].put("after-rejoin", "replicated-after-rejoin")
        assert r.status_code == 200, (
            f"PUT after node 2 rejoined: expected 200, got {r.status_code}"
        )

        # Make node 2 primary so reads cannot hide missing local state through
        # a redirect to node 0.
        node_2_only = {"defaultShard": [conductor.get_node(2).get_view()]}
        r = fx.clients[2].send_view(node_2_only)
        assert r.status_code == 200, (
            f"node 2 singleton view: expected 200, got {r.status_code}"
        )

        expected = {
            "before-removal": "present-everywhere",
            "while-removed": "missed-by-node-2",
            "after-rejoin": "replicated-after-rejoin",
        }
        for key, value in expected.items():
            r = clients[2].get(key)
            assert r.status_code == 200, (
                f"local GET {key!r}: expected 200, got {r.status_code}"
            )
            assert r.text == value, (
                f"local GET {key!r}: expected {value!r}, got {r.text!r}"
            )

        conductor.dump_all_container_logs(dir)
    return True, "ok"
