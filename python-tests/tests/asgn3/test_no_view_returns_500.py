from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient
from ...utils.util import Logger


def test_no_view_returns_500(conductor: ClusterConductor, dir, log: Logger):
    conductor.spawn_cluster(node_count=1, broadcast_view=False)

    endpoint = conductor.node_external_endpoint(0)
    client = KVSClient(endpoint)

    r = client.put("some-key", "some-value")
    assert r.status_code == 500, f"expected 500 before view, got {r.status_code}"

    r = client.get("some-key")
    assert r.status_code == 500, f"expected 500 before view, got {r.status_code}"

    view = conductor.get_view()
    client.send_view(view)

    r = client.put("some-key", "some-value")
    assert r.status_code == 200, f"expected 200 after view set, got {r.status_code}"

    conductor.dump_all_container_logs(dir)
    conductor.destroy_cluster()

    return True, "ok"
