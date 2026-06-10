import time
import requests
from concurrent.futures import ThreadPoolExecutor

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

BOUND = 3.0


def _put(url, value):
    start = time.time()
    try:
        r = requests.put(
            url, data=value, headers={"Content-Type": "text/plain"},
            allow_redirects=False, timeout=BOUND + 5,
        )
        return r.status_code, time.time() - start
    except requests.exceptions.RequestException:
        return "hung", time.time() - start


def test_writes_not_wedged_after_backup_crash(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary = fx.clients[0]
        conductor.crash_machine(1)

        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(
                requests.put,
                f"{primary.base_url}/data/key-a",
                data="a",
                headers={"Content-Type": "text/plain"},
                allow_redirects=False,
                timeout=BOUND,
            )
            time.sleep(1)

            new_view = {"defaultShard": [view["defaultShard"][0]]}
            assert primary.send_view(new_view).status_code == 200

            try:
                pending.result()
            except requests.exceptions.Timeout:
                pass

        time.sleep(1)
        for key, value in (("key-b", "b"), ("key-c", "c")):
            status, elapsed = _put(f"{primary.base_url}/data/{key}", value)
            assert status == 200 and elapsed < BOUND, (
                f"PUT after view shrink failed: key={key} status={status} elapsed={elapsed:.2f}s"
            )

        for k, v in (("key-b", "b"), ("key-c", "c")):
            r = requests.get(f"{primary.base_url}/data/{k}", allow_redirects=False, timeout=5)
            assert r.status_code == 200 and r.text == v, (
                f"GET '{k}' got status={r.status_code} body='{r.text}'"
            )

        conductor.dump_all_container_logs(dir)

    return True, "ok"
