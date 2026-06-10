import time
import requests

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger

BOUND = 3.0


def test_put_completes_when_backup_partitioned(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        view = conductor.get_view()
        fx.broadcast_view(view)
        time.sleep(1)

        primary = fx.clients[0]

        r = primary.put("seed", "ok")
        assert r.status_code == 200, f"seed PUT failed: {r.status_code}"

        conductor.partition_nodes([0], [1])

        try:
            requests.put(
                f"{primary.base_url}/data/while-partitioned",
                data="value",
                headers={"Content-Type": "text/plain"},
                allow_redirects=False,
                timeout=BOUND,
            )
            raise AssertionError("PUT should not be acknowledged while a backup remains partitioned in the view")
        except requests.exceptions.Timeout:
            pass

        conductor.heal_partition()
        time.sleep(2)

        r = primary.put("while-partitioned", "value")
        assert r.status_code == 200, f"PUT after healing partition got {r.status_code}"

        r = requests.get(f"{primary.base_url}/data/while-partitioned", allow_redirects=False, timeout=5)
        assert r.status_code == 200 and r.text == "value"
        conductor.dump_all_container_logs(dir)

    return True, "ok"
