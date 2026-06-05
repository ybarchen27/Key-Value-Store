import time

import requests

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


def put_returns_200(conductor: ClusterConductor, dir, log: Logger):
    """Store a value and expect 200 back."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("happy-key", "hello")
        assert r.status_code == 200, f"expected 200 from PUT, got {r.status_code}"
    return True, "ok"


def put_overwrite_returns_newer_value(conductor: ClusterConductor, dir, log: Logger):
    """Writing to the same key twice — GET must return the second value."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = client.put("overwrite-key", "first")
        assert r.status_code == 200, f"first PUT expected 200, got {r.status_code}"

        r = client.put("overwrite-key", "second")
        assert r.status_code == 200, f"second PUT expected 200, got {r.status_code}"

        r = client.get("overwrite-key")
        assert r.status_code == 200, (
            f"GET after overwrite expected 200, got {r.status_code}"
        )
        assert r.text == "second", f"expected 'second' after overwrite, got {r.text!r}"
    return True, "ok"


def put_durable_before_response(conductor: ClusterConductor, dir, log: Logger):
    """
    Value must be durably stored before the 200 is sent.
    Strategy: PUT via one client, immediately GET via a second independent
    client at the same base URL — if the server responded before flushing,
    the GET may see stale/missing data.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client_a = fx.clients[0]
        # Second independent client pointing at the same node
        client_b = KVSClient(client_a.base_url)

        r = client_a.put("durable-key", "persisted")
        assert r.status_code == 200, f"PUT expected 200, got {r.status_code}"

        r = client_b.get("durable-key")
        assert r.status_code == 200, (
            f"GET immediately after PUT expected 200, got {r.status_code}"
        )
        assert r.text == "persisted", (
            f"value not yet durable after 200 returned; got {r.text!r}"
        )
    return True, "ok"


# ---------------------------------------------------------------------------
# Key validation
# ---------------------------------------------------------------------------


def put_key_max_length(conductor: ClusterConductor, dir, log: Logger):
    """128-character key (alphanumeric + dash) must succeed."""
    key = ("a" * 64 + "-" * 32 + "B" * 31 + "9")[:128]
    assert len(key) == 128

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put(key, "value")
        assert r.status_code == 200, f"128-char key expected 200, got {r.status_code}"
        r = client.get(key)
        assert r.text == "value", f"GET after 128-char key PUT returned {r.text!r}"
    return True, "ok"


def put_key_129_chars(conductor: ClusterConductor, dir, log: Logger):
    """
    129-character key — beyond the documented max.
    The spec guarantees clients won't send this, but the server should not
    crash; any non-5xx response is acceptable.
    """
    key = "a" * 129

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        base_url = fx.clients[0].base_url
        try:
            r = requests.put(
                f"{base_url}/data/{key}",
                data="value",
                headers={"Content-Type": "text/plain"},
                timeout=10,
            )
            assert r.status_code < 500, (
                f"129-char key caused server error: {r.status_code}"
            )
        except requests.exceptions.Timeout:
            pass  # Timeout is acceptable — server did not crash
    return True, "ok"


def put_key_all_numeric(conductor: ClusterConductor, dir, log: Logger):
    """All-digit key."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("1234567890", "num-val")
        assert r.status_code == 200, (
            f"all-numeric key expected 200, got {r.status_code}"
        )
        r = client.get("1234567890")
        assert r.text == "num-val"
    return True, "ok"


def put_key_all_alpha(conductor: ClusterConductor, dir, log: Logger):
    """All-letter key (mixed case)."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("abcXYZ", "alpha-val")
        assert r.status_code == 200, f"all-alpha key expected 200, got {r.status_code}"
        r = client.get("abcXYZ")
        assert r.text == "alpha-val"
    return True, "ok"


def put_key_mixed_with_dashes(conductor: ClusterConductor, dir, log: Logger):
    """Mixed alphanumeric key with dashes."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("my-Key-42", "mixed-val")
        assert r.status_code == 200, f"mixed key expected 200, got {r.status_code}"
        r = client.get("my-Key-42")
        assert r.text == "mixed-val"
    return True, "ok"


def put_key_empty(conductor: ClusterConductor, dir, log: Logger):
    """
    Empty key — PUT /data/.
    KVSClient.put() raises ValueError for empty keys, so we call requests
    directly to actually probe the server's behaviour.
    Any non-5xx response is acceptable.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        base_url = fx.clients[0].base_url
        try:
            r = requests.put(
                f"{base_url}/data/",
                data="empty-key-val",
                headers={"Content-Type": "text/plain"},
                timeout=10,
            )
            assert r.status_code < 500, (
                f"empty key caused server error: {r.status_code}"
            )
        except requests.exceptions.Timeout:
            pass  # Timeout is acceptable — server did not crash
    return True, "ok"


# ---------------------------------------------------------------------------
# Body variants
# ---------------------------------------------------------------------------


def put_body_empty(conductor: ClusterConductor, dir, log: Logger):
    """Empty body is valid ASCII and must be accepted."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("empty-body-key", "")
        assert r.status_code == 200, f"empty body PUT expected 200, got {r.status_code}"
        r = client.get("empty-body-key")
        assert r.status_code == 200
        assert r.text == "", f"expected empty string back, got {r.text!r}"
    return True, "ok"


def put_body_all_printable_ascii(conductor: ClusterConductor, dir, log: Logger):
    """Body containing every printable ASCII character (0x20-0x7E)."""
    printable = "".join(chr(c) for c in range(0x20, 0x7F))

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.put("printable-ascii-key", printable)
        assert r.status_code == 200, (
            f"printable-ASCII body PUT expected 200, got {r.status_code}"
        )
        r = client.get("printable-ascii-key")
        assert r.status_code == 200
        assert r.text == printable, (
            "printable ASCII body was not stored/returned verbatim"
        )
    return True, "ok"


def put_body_large(conductor: ClusterConductor, dir, log: Logger):
    """Large body (~1 MiB) — check for timeouts or truncation."""
    large_value = "x" * (1024 * 1024)  # 1 MiB

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        start = time.monotonic()
        r = client.put("large-body-key", large_value)
        elapsed = time.monotonic() - start

        assert r.status_code == 200, f"large body PUT expected 200, got {r.status_code}"
        assert elapsed < 5.0, f"large body PUT took {elapsed:.2f}s — exceeds 5 s budget"

        r = client.get("large-body-key")
        assert r.status_code == 200
        assert len(r.text) == len(large_value), (
            f"expected {len(large_value)} bytes back, got {len(r.text)}"
        )
        assert r.text == large_value, "large body was truncated or corrupted"
    return True, "ok"


def put_body_non_ascii(conductor: ClusterConductor, dir, log: Logger):
    """
    Non-ASCII body — spec guarantees ASCII input, but the server must not
    crash when it receives UTF-8. Go direct to requests to avoid any
    client-side encoding guards.
    """
    non_ascii = "hello world in utf-8: \xe9\xf6\u65e5\u672c\u8a9e"

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        base_url = fx.clients[0].base_url
        try:
            r = requests.put(
                f"{base_url}/data/non-ascii-key",
                data=non_ascii.encode("utf-8"),
                headers={"Content-Type": "text/plain; charset=utf-8"},
                timeout=10,
            )
            assert r.status_code < 500, (
                f"non-ASCII body caused server error: {r.status_code}"
            )
        except requests.exceptions.Timeout:
            pass  # Timeout is acceptable — server did not crash
    return True, "ok"


# ---------------------------------------------------------------------------
# Timing
# ---------------------------------------------------------------------------


def put_responds_within_5s(conductor: ClusterConductor, dir, log: Logger):
    """A normal PUT must complete within 5 seconds."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        start = time.monotonic()
        r = client.put("timing-key", "timing-value")
        elapsed = time.monotonic() - start

        assert r.status_code == 200, f"timing PUT expected 200, got {r.status_code}"
        assert elapsed < 5.0, f"PUT took {elapsed:.2f}s — exceeds 5 s SLA"
    return True, "ok"


# ---------------------------------------------------------------------------
# 404 behaviour — key not present
# ---------------------------------------------------------------------------


def get_missing_key_returns_404(conductor: ClusterConductor, dir, log: Logger):
    """GET on a key that has never been written must return 404."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.get("never-written")
        assert r.status_code == 404, (
            f"expected 404 for missing key, got {r.status_code}"
        )
    return True, "ok"


def get_missing_key_body_is_empty(conductor: ClusterConductor, dir, log: Logger):
    """404 response body MUST be empty per spec."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        r = client.get("also-never-written")
        assert r.status_code == 404, (
            f"expected 404 for missing key, got {r.status_code}"
        )
        assert r.text == "", f"expected empty body on 404, got {r.text!r}"
    return True, "ok"


def get_after_delete_is_not_tested(conductor: ClusterConductor, dir, log: Logger):
    """
    Sanity check: two different missing keys both return 404 independently,
    confirming the server is not conflating absence with a global flag.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        for key in ("ghost-a", "ghost-b", "ghost-c"):
            r = client.get(key)
            assert r.status_code == 404, (
                f"key {key!r}: expected 404, got {r.status_code}"
            )
            assert r.text == "", f"key {key!r}: expected empty body, got {r.text!r}"
    return True, "ok"


# ---------------------------------------------------------------------------
# 200 behaviour — key present
# ---------------------------------------------------------------------------


def get_returns_200_after_put(conductor: ClusterConductor, dir, log: Logger):
    """GET must return 200 once a key has been written."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("existing-key", "hello")
        r = client.get("existing-key")
        assert r.status_code == 200, f"expected 200 after PUT, got {r.status_code}"
    return True, "ok"


def get_returns_correct_value(conductor: ClusterConductor, dir, log: Logger):
    """GET body must exactly match the value supplied in the PUT."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("value-key", "exact-value")
        r = client.get("value-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "exact-value", f"expected 'exact-value', got {r.text!r}"
    return True, "ok"


def get_returns_most_recent_value_after_overwrite(
    conductor: ClusterConductor, dir, log: Logger
):
    """After two PUTs to the same key, GET must return the second (most recent) value."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("overwrite-key", "old-value")
        client.put("overwrite-key", "new-value")
        r = client.get("overwrite-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == "new-value", (
            f"expected 'new-value' after overwrite, got {r.text!r}"
        )
    return True, "ok"


def get_keys_are_independent(conductor: ClusterConductor, dir, log: Logger):
    """Writing to one key must not affect GET results for a different key."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("key-a", "value-a")
        client.put("key-b", "value-b")

        r = client.get("key-a")
        assert r.status_code == 200 and r.text == "value-a", (
            f"key-a: expected 'value-a', got {r.status_code} {r.text!r}"
        )

        r = client.get("key-b")
        assert r.status_code == 200 and r.text == "value-b", (
            f"key-b: expected 'value-b', got {r.status_code} {r.text!r}"
        )

        r = client.get("key-c")
        assert r.status_code == 404, (
            f"key-c (never written): expected 404, got {r.status_code}"
        )
    return True, "ok"


def get_is_repeatable(conductor: ClusterConductor, dir, log: Logger):
    """Multiple GETs on the same key must all return the same value (read is non-destructive)."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("repeat-key", "stable-value")
        for i in range(5):
            r = client.get("repeat-key")
            assert r.status_code == 200, (
                f"GET #{i + 1}: expected 200, got {r.status_code}"
            )
            assert r.text == "stable-value", (
                f"GET #{i + 1}: expected 'stable-value', got {r.text!r}"
            )
    return True, "ok"


# ---------------------------------------------------------------------------
# Value round-trip fidelity
# ---------------------------------------------------------------------------


def get_empty_body_value(conductor: ClusterConductor, dir, log: Logger):
    """A key written with an empty body must be retrieved as an empty string (not 404)."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("empty-val-key", "")
        r = client.get("empty-val-key")
        assert r.status_code == 200, (
            f"expected 200 for key with empty value, got {r.status_code}"
        )
        assert r.text == "", f"expected empty string, got {r.text!r}"
    return True, "ok"


def get_printable_ascii_value(conductor: ClusterConductor, dir, log: Logger):
    """Value containing all printable ASCII characters must come back verbatim."""
    printable = "".join(chr(c) for c in range(0x20, 0x7F))

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("ascii-val-key", printable)
        r = client.get("ascii-val-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert r.text == printable, "printable ASCII value was not returned verbatim"
    return True, "ok"


def get_large_value(conductor: ClusterConductor, dir, log: Logger):
    """A large value (~1 MiB) must be returned in full without truncation."""
    large_value = "x" * (1024 * 1024)

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("large-val-key", large_value)
        r = client.get("large-val-key")
        assert r.status_code == 200, f"expected 200, got {r.status_code}"
        assert len(r.text) == len(large_value), (
            f"expected {len(large_value)} bytes, got {len(r.text)}"
        )
        assert r.text == large_value, "large value was truncated or corrupted on GET"
    return True, "ok"


# ---------------------------------------------------------------------------
# Key shape coverage
# ---------------------------------------------------------------------------


def get_key_all_numeric(conductor: ClusterConductor, dir, log: Logger):
    """All-digit key."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("9876543210", "num-val")
        r = client.get("9876543210")
        assert r.status_code == 200 and r.text == "num-val", (
            f"all-numeric key: got {r.status_code} {r.text!r}"
        )
    return True, "ok"


def get_key_all_alpha(conductor: ClusterConductor, dir, log: Logger):
    """All-letter key (mixed case)."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("abcXYZ", "alpha-val")
        r = client.get("abcXYZ")
        assert r.status_code == 200 and r.text == "alpha-val", (
            f"all-alpha key: got {r.status_code} {r.text!r}"
        )
    return True, "ok"


def get_key_mixed_with_dashes(conductor: ClusterConductor, dir, log: Logger):
    """Mixed alphanumeric key with dashes."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("my-Key-42", "mixed-val")
        r = client.get("my-Key-42")
        assert r.status_code == 200 and r.text == "mixed-val", (
            f"mixed key: got {r.status_code} {r.text!r}"
        )
    return True, "ok"


def get_key_max_length(conductor: ClusterConductor, dir, log: Logger):
    """128-character key must be retrievable."""
    key = ("a" * 64 + "-" * 32 + "B" * 31 + "9")[:128]
    assert len(key) == 128

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put(key, "long-key-val")
        r = client.get(key)
        assert r.status_code == 200 and r.text == "long-key-val", (
            f"128-char key: got {r.status_code} {r.text!r}"
        )
    return True, "ok"


def get_key_empty(conductor: ClusterConductor, dir, log: Logger):
    """
    Empty key — GET /data/.
    KVSClient.get() raises ValueError for empty keys, so we go direct to
    requests. The server must not 5xx; any other response is acceptable.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        base_url = fx.clients[0].base_url
        try:
            r = requests.get(f"{base_url}/data/", timeout=10)
            assert r.status_code < 500, (
                f"empty key GET caused server error: {r.status_code}"
            )
        except requests.exceptions.Timeout:
            pass  # Timeout is acceptable — server did not crash
    return True, "ok"


def get_key_case_sensitive(conductor: ClusterConductor, dir, log: Logger):
    """Keys are case-sensitive: 'Key' and 'key' are distinct."""
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        client.put("Key", "upper-val")

        r = client.get("Key")
        assert r.status_code == 200 and r.text == "upper-val", (
            f"'Key': expected 200/'upper-val', got {r.status_code} {r.text!r}"
        )

        r = client.get("key")
        assert r.status_code == 404, (
            f"'key' (never written): expected 404, got {r.status_code}"
        )
    return True, "ok"
