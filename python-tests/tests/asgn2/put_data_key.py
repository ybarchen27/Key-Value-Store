from ...utils.kvs_multi_client import KVSMultiClient

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger

import base64
import json


def decode_causal_cookie(set_cookie_header):
    """
    Extract and decode causal-context cookie from Set-Cookie.
    """
    assert set_cookie_header is not None

    cookie_value = set_cookie_header.split("causal-context=", 1)[1].split(";", 1)[0]
    padded = cookie_value + "=" * (-len(cookie_value) % 4)

    return json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))

# ensure the put path return valid key, ascii body, cookie and 200 status code
def test_put_data_stores_ascii_value_and_returns_cookie(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        r = client.put(0, "foo", "hello")

        assert r.status_code == 200, (
            f"expected 200 for valid PUT, got {r.status_code}"
        )
        assert "Set-Cookie" in r.headers, (
            "expected PUT response to include Set-Cookie"
        )

        cookie = decode_causal_cookie(r.headers["Set-Cookie"])

        assert "foo" in cookie, "expected cookie to contain key 'foo'"
        assert "vc" in cookie["foo"], "expected cookie entry to contain vector clock"
        assert "node" in cookie["foo"], "expected cookie entry to contain node id"

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# it verified that once PUT returns, future GETs can return the stored value.
def test_put_data_value_can_be_read_after_stored(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        r = client.put(0, "read-after-put", "value1")
        assert r.status_code == 200, (
            f"expected 200 for PUT, got {r.status_code}"
        )

        g = client.get(0, "read-after-put")

        assert g.status_code == 200, (
            f"expected 200 for GET after PUT, got {g.status_code}"
        )
        assert g.text == "value1", (
            f"expected value1, got {g.text}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# check if the get will rejects the invalid key
def test_put_data_rejects_invalid_key_characters(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        r = client.put(0, "bad_key", "value")

        assert r.status_code == 400, (
            f"expected 400 for invalid key, got {r.status_code}"
        )
        assert r.text == "", (
            f"expected empty body for invalid key, got {r.text}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# it checks whether the put endpoint will reject non_ascii body
def test_put_data_rejects_non_ascii_body(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        # KVSMultiClient may encode strings for you. If it cannot send raw bytes,
        # this test may need to use KVSClient or requests directly.
        r = client.put(0, "nonascii", "é")

        assert r.status_code == 400, (
            f"expected 400 for non-ASCII body, got {r.status_code}"
        )
        assert r.text == "", (
            f"expected empty body for non-ASCII body, got {r.text}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# because regex allow 0 length,make sure the put return 200 with empty key 
def test_put_data_allows_empty_key_because_regex_allows_zero_length(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        r = client.put(0, "", "empty-key-value")

        assert r.status_code == 200, (
            f"expected 200 for zero-length key, got {r.status_code}"
        )
        assert "Set-Cookie" in r.headers, (
            "expected Set-Cookie for zero-length key PUT"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# check if the endpoint return 400 error for key length exceed 128
def test_put_data_rejects_key_longer_than_128_chars(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        key = "a" * 129
        r = client.put(0, key, "value")

        assert r.status_code == 400, (
            f"expected 400 for key longer than 128 chars, got {r.status_code}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"

# after client write to server a, the client will receive a cookie sent from server a with casual history of a.
# the client send that cookie when writing to the server b, the b vector clock should include the casual history from a
def test_put_data_updates_cookie_for_multiple_writes_same_client(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        fx.broadcast_view(conductor.get_view())

        client = KVSMultiClient(conductor)

        r1 = client.put(0, "a", "one")
        assert r1.status_code == 200, (
            f"expected 200 for first PUT, got {r1.status_code}"
        )

        r2 = client.put(0, "b", "two")
        assert r2.status_code == 200, (
            f"expected 200 for second PUT, got {r2.status_code}"
        )

        assert "Set-Cookie" in r2.headers, (
            "expected second PUT to include Set-Cookie"
        )

        cookie = decode_causal_cookie(r2.headers["Set-Cookie"])

        assert "a" in cookie, (
            "expected cookie after second PUT to still include first key"
        )
        assert "b" in cookie, (
            "expected cookie after second PUT to include second key"
        )
        assert cookie["b"]["vc"], (
            "expected second write to have non-empty vector clock"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"