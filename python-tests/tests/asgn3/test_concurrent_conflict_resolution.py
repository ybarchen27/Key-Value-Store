import time
import threading
import requests
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_concurrent_conflict_resolution(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_client = fx.clients[0]

        results = {}
        lock = threading.Lock()

        def writer(idx):
            c = KVSClient(primary_client.base_url)
            r = c.put("contested", f"writer-{idx}")
            with lock:
                results[idx] = r.status_code

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        ok = [i for i, sc in results.items() if sc == 200]
        assert ok, f"no concurrent write succeeded: {results}"

        time.sleep(1)

        r = primary_client.get("contested")
        assert r.status_code == 200, f"read after concurrent writes: {r.status_code}"
        winner = r.text
        assert winner.startswith("writer-"), f"unexpected value '{winner}'"

        for _ in range(3):
            r = primary_client.get("contested")
            assert r.status_code == 200 and r.text == winner, (
                f"value not stable: got '{r.text}', expected '{winner}'"
            )

        for i in range(len(view["defaultShard"])):
            r = requests.get(f"{fx.clients[i].base_url}/internal/keys", timeout=5)
            assert r.status_code == 200, f"node {i} internal/keys failed: {r.status_code}"
            stored = r.json()
            assert stored.get("contested") == winner, (
                f"node {i} stored '{stored.get('contested')}', expected '{winner}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"