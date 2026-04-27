from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def test_put_view_returns_200(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        client = fx.clients[0]
        view = conductor.get_view()

        r = client.send_view(view)

        assert r.status_code == 200, f"expected 200, got {r.status_code}"

    return True, "ok"


def test_put_view_returns_empty_body(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        client = fx.clients[0]
        view = conductor.get_view()

        r = client.send_view(view)

        assert r.text == "", f"expected empty body, got '{r.text}'"

    return True, "ok"


def test_put_view_accepts_empty_default_shard(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        client = fx.clients[0]

        r = client.send_view({"defaultShard": []})

        assert r.status_code == 200, f"expected 200, got {r.status_code}"

    return True, "ok"


def test_put_view_accepts_multiple_nodes(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        client = fx.clients[0]
        view = conductor.get_view()

        r = client.send_view(view)

        assert r.status_code == 200, f"expected 200, got {r.status_code}"

    return True, "ok"


def test_put_view_accepts_replacing_previous_view(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        client = fx.clients[0]

        client.send_view({"defaultShard": []})
        r = client.send_view(conductor.get_view())

        assert r.status_code == 200, f"expected 200, got {r.status_code}"

    return True, "ok"
