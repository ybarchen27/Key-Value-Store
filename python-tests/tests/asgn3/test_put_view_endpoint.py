import requests

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def test_put_view_installs_direct_view(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        view = conductor.get_view()
        r = client.send_view(view)
        assert r.status_code == 200, f"expected 200 for PUT /view, got {r.status_code}"
        assert r.text == "", f"expected empty body, got '{r.text}'"

        r = client.put("after-view", "value")
        assert r.status_code == 200, f"expected PUT to work after view, got {r.status_code}"

        r = client.get("after-view")
        assert r.status_code == 200, f"expected GET after PUT, got {r.status_code}"
        assert r.text == "value", f"expected 'value', got '{r.text}'"

    return True, "ok"


def test_put_view_accepts_wrapped_view(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        view = conductor.get_view()

        r = requests.put(f"{client.base_url}/view", json={"view": view}, timeout=10)
        assert r.status_code == 200, f"expected 200 for wrapped view, got {r.status_code}"
        assert r.text == "", f"expected empty body, got '{r.text}'"

        r = client.put("wrapped-view", "works")
        assert r.status_code == 200, f"expected PUT to work after wrapped view, got {r.status_code}"

        r = client.get("wrapped-view")
        assert r.status_code == 200, f"expected GET after PUT, got {r.status_code}"
        assert r.text == "works", f"expected 'works', got '{r.text}'"

    return True, "ok"


def test_put_view_updates_primary_after_view_change(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        first_view = conductor.get_view()
        fx.broadcast_view(first_view)

        primary_client = fx.clients[0]
        backup_client = fx.clients[1]

        r = requests.put(
            f"{backup_client.base_url}/data/redirect-check",
            data="before",
            headers={"Content-Type": "text/plain"},
            timeout=10,
            allow_redirects=False,
        )
        assert r.status_code == 307, (
            f"node 1 should redirect to node 0 under the first view, got {r.status_code}"
        )
        primary_address = first_view["defaultShard"][0]["address"]
        expected_location = f"http://{primary_address}/data/redirect-check"
        assert r.headers.get("Location") == expected_location, (
            f"expected redirect to {expected_location}, got {r.headers.get('Location')}"
        )

        r = requests.put(
            f"{primary_client.base_url}/data/redirect-check",
            data="before",
            headers={"Content-Type": "text/plain"},
            timeout=10,
            allow_redirects=False,
        )
        assert r.status_code == 200, (
            f"redirect target node 0 should handle the PUT directly, got {r.status_code}"
        )

        second_view = {
            "defaultShard": [
                first_view["defaultShard"][1]
            ]
        }
        r = backup_client.send_view(second_view)
        assert r.status_code == 200, f"expected 200 for updated view, got {r.status_code}"
        assert r.text == "", f"expected empty body, got '{r.text}'"

        r = requests.put(
            f"{backup_client.base_url}/data/redirect-check",
            data="after",
            headers={"Content-Type": "text/plain"},
            timeout=10,
            allow_redirects=False,
        )
        assert r.status_code == 200, (
            f"node 1 should become primary after the view change, got {r.status_code}"
        )

        r = backup_client.get("redirect-check")
        assert r.status_code == 200, f"expected GET after view change, got {r.status_code}"
        assert r.text == "after", f"expected 'after', got '{r.text}'"

    return True, "ok"


def test_put_view_rejects_malformed_body(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = requests.put(
            f"{client.base_url}/view",
            data="{bad json",
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        assert r.status_code == 400, f"expected 400 for malformed view, got {r.status_code}"

    return True, "ok"
