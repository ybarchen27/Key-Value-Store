import time
import requests
import threading
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger


def test_stress(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary_url = fx.clients[0].base_url

        num_writers = 8
        writes_per_writer = 15
        errors = []
        lock = threading.Lock()

        def writer(wid):
            c = KVSClient(primary_url)
            for j in range(writes_per_writer):
                key = f"w{wid}-k{j}"
                r = c.put(key, f"w{wid}-v{j}")
                if r.status_code != 200:
                    with lock:
                        errors.append((key, r.status_code))

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(num_writers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"writes failed under load: {errors[:10]}"

        time.sleep(1)

        primary = KVSClient(primary_url)
        for w in range(num_writers):
            for j in range(writes_per_writer):
                key = f"w{w}-k{j}"
                r = primary.get(key)
                assert r.status_code == 200, f"{key} missing: {r.status_code}"
                assert r.text == f"w{w}-v{j}", (
                    f"{key} corrupted: got '{r.text}'"
                )

        samples = {"w0-k0": "w0-v0", "w3-k7": "w3-v7", "w7-k14": "w7-v14"}
        for key, want in samples.items():
            r = primary.get(key)
            assert r.status_code == 200 and r.text == want, (
                f"primary key {key}: got '{r.text}', expected '{want}'"
            )

        for i in range(len(view["defaultShard"])):
            r = requests.get(f"{fx.clients[i].base_url}/internal/keys", timeout=5)
            assert r.status_code == 200, f"node {i} internal/keys failed: {r.status_code}"
            stored = r.json()
            for key, want in samples.items():
                assert stored.get(key) == want, (
                    f"node {i} key {key}: got '{stored.get(key)}', expected '{want}'"
                )

        conductor.dump_all_container_logs(dir)

    return True, "ok"