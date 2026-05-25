import time
import requests
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_nonempty_rejoin_syncs(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        full_view = conductor.get_view()
        fx.broadcast_view(full_view)
        time.sleep(1)

        primary_client = fx.clients[0]

        r = primary_client.put("k0", "v0")
        assert r.status_code == 200, f"initial put failed: {r.status_code}"

        shrunk_view = {
            "defaultShard": [
                n for n in full_view["defaultShard"] if n["id"] != 2
            ]
        }
        fx.send_view(0, shrunk_view)
        fx.send_view(1, shrunk_view)
        time.sleep(1)

        for i in range(1, 5):
            r = primary_client.put(f"k{i}", f"v{i}")
            assert r.status_code == 200, f"put k{i} failed: {r.status_code}"

        node2_url = fx.clients[2].base_url
        r = requests.get(f"{node2_url}/internal/keys", timeout=5)
        assert r.status_code == 200, f"node 2 internal/keys failed: {r.status_code}"
        before = r.json()
        assert "k4" not in before, (
            f"node 2 should be missing newer keys before rejoin, has {sorted(before)}"
        )

        fx.send_view(0, full_view)
        fx.send_view(1, full_view)
        fx.send_view(2, full_view)
        time.sleep(2)

        r = requests.get(f"{node2_url}/internal/keys", timeout=5)
        assert r.status_code == 200, f"node 2 internal/keys after rejoin: {r.status_code}"
        after = r.json()
        for i in range(5):
            assert after.get(f"k{i}") == f"v{i}", (
                f"node 2 missing k{i} after rejoin: stored '{after.get(f'k{i}')}', "
                f"full store {sorted(after)}"
            )

        r = primary_client.put("k5", "v5")
        assert r.status_code == 200, f"post-rejoin put failed: {r.status_code}"

        r = requests.get(f"{node2_url}/internal/keys", timeout=5)
        assert r.json().get("k5") == "v5", (
            f"node 2 did not receive post-rejoin write: {r.json().get('k5')}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
