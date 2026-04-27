from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger

import requests


def test_put_then_get_empty_key_returns_value(
    conductor: ClusterConductor, dir, log: Logger
):
    """
    PUT /data/ (empty key), then GET /data/ should return the stored value.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        url = conductor.node_external_endpoint(0)

        # PUT empty key
        put_res = requests.put(
            f"{url}/data/",
            data=b"empty-key-value",
            headers={"Content-Type": "text/plain"},
            timeout=5,
        )

        assert put_res.status_code == 200, (
            f"expected 200 for PUT empty key, got {put_res.status_code}"
        )
        assert "Set-Cookie" in put_res.headers, (
            "expected Set-Cookie in PUT response"
        )

        # GET empty key
        get_res = requests.get(
            f"{url}/data/",
            headers={"Cookie": put_res.headers["Set-Cookie"]},
            timeout=5,
        )

        assert get_res.status_code == 200, (
            f"expected 200 for GET empty key, got {get_res.status_code}"
        )
        assert get_res.text == "empty-key-value", (
            f"expected 'empty-key-value', got '{get_res.text}'"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"