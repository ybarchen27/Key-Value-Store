import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSClient, KVSTestFixture
from provided_tests.utils.util import Logger


def concurrent_puts_distinct_keys(conductor: ClusterConductor, dir, log: Logger):
    """
    Fire N PUTs in parallel to distinct keys — all must succeed and all
    values must be readable afterward. Tests that the server handles
    concurrent writes without dropping requests or corrupting state.
    """
    keys = [f"concurrent-key-{i}" for i in range(10)]

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        with ThreadPoolExecutor(max_workers=len(keys)) as pool:
            futures = {pool.submit(client.put, k, f"val-{k}"): k for k in keys}
            for future in as_completed(futures):
                key = futures[future]
                r = future.result()
                assert r.status_code == 200, (
                    f"concurrent PUT {key!r}: expected 200, got {r.status_code}"
                )

        # serial reads to verify all writes landed
        for key in keys:
            r = client.get(key)
            assert r.status_code == 200, (
                f"GET after concurrent PUT {key!r}: expected 200, got {r.status_code}"
            )
            assert r.text == f"val-{key}", (
                f"GET {key!r}: expected 'val-{key}', got {r.text!r}"
            )

        conductor.dump_all_container_logs(dir)
    return True, "ok"


def concurrent_gets_same_key(conductor: ClusterConductor, dir, log: Logger):
    """
    Seed a key then fire N concurrent GETs — all must return the same value.
    Tests that reads under concurrency are consistent and non-destructive.
    """
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = client.put("shared-key", "shared-value")
        assert r.status_code == 200, f"seed PUT: expected 200, got {r.status_code}"

        results = []
        errors = []

        def do_get():
            try:
                r = client.get("shared-key")
                results.append((r.status_code, r.text))
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=do_get) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"concurrent GETs raised exceptions: {errors}"
        for code, text in results:
            assert code == 200, f"concurrent GET: expected 200, got {code}"
            assert text == "shared-value", (
                f"concurrent GET: expected 'shared-value', got {text!r}"
            )

        conductor.dump_all_container_logs(dir)
    return True, "ok"


def concurrent_puts_and_gets_mixed(conductor: ClusterConductor, dir, log: Logger):
    """
    Mix of concurrent PUTs and GETs to distinct keys — PUTs and GETs
    are on non-overlapping keys so results are deterministic. Tests
    that reads and writes don't interfere with each other under concurrency.
    """
    put_keys = [f"put-key-{i}" for i in range(5)]
    get_keys = [f"get-key-{i}" for i in range(5)]

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        # pre-seed the get keys
        for key in get_keys:
            r = client.put(key, f"pre-{key}")
            assert r.status_code == 200, f"seed PUT {key!r}: expected 200"

        errors = []

        def do_put(key):
            try:
                r = client.put(key, f"val-{key}")
                assert r.status_code == 200, (
                    f"PUT {key!r}: expected 200, got {r.status_code}"
                )
            except Exception as e:
                errors.append(str(e))

        def do_get(key):
            try:
                r = client.get(key)
                assert r.status_code == 200, (
                    f"GET {key!r}: expected 200, got {r.status_code}"
                )
                assert r.text == f"pre-{key}", (
                    f"GET {key!r}: expected 'pre-{key}', got {r.text!r}"
                )
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=do_put, args=(k,)) for k in put_keys] + [
            threading.Thread(target=do_get, args=(k,)) for k in get_keys
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"concurrent mixed ops failed:\n" + "\n".join(errors)

        conductor.dump_all_container_logs(dir)
    return True, "ok"


def concurrent_overwrites_same_key(conductor: ClusterConductor, dir, log: Logger):
    """
    N threads all PUT to the same key simultaneously. We can't assert which
    value wins, but we CAN assert: the server doesn't crash, all PUTs return
    200, and a subsequent GET returns exactly one of the written values
    (no corruption, no empty body, no 404).
    """
    n = 10
    values = [f"racer-{i}" for i in range(n)]

    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]
        errors = []

        def do_put(val):
            try:
                r = client.put("race-key", val)
                assert r.status_code == 200, (
                    f"concurrent overwrite PUT: expected 200, got {r.status_code}"
                )
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=do_put, args=(v,)) for v in values]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"concurrent overwrites raised:\n" + "\n".join(errors)

        r = client.get("race-key")
        assert r.status_code == 200, (
            f"GET after concurrent overwrites: expected 200, got {r.status_code}"
        )
        assert r.text in values, (
            f"GET after concurrent overwrites: value {r.text!r} was not one of the written values"
        )
        log(f"  winner after concurrent overwrites: {r.text!r}")

        conductor.dump_all_container_logs(dir)
    return True, "ok"
