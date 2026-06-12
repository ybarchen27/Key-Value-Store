import time
import requests

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def test_deposed_primary_no_stale_reads(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        full = conductor.get_view()
        by_id = {n["id"]: n for n in full["defaultShard"]}

        view = {"shardA": [by_id[0], by_id[1]]}
        for i in range(2):
            assert fx.clients[i].send_view(view).status_code == 200, f"node {i} /view failed"
        time.sleep(1)

        r = requests.put(
            f"{fx.clients[0].base_url}/data/zombie-key",
            data="old-value",
            headers={"Content-Type": "text/plain"},
            allow_redirects=False,
            timeout=5,
        )
        assert r.status_code == 200, f"seed PUT failed: {r.status_code}"

        conductor.partition_nodes([0], [1])

        new_view = {"shardA": [by_id[1]]}
        assert fx.clients[1].send_view(new_view).status_code == 200, (
            "healthy-side /view failed"
        )
        time.sleep(1)

        r = requests.put(
            f"{fx.clients[1].base_url}/data/zombie-key",
            data="new-value",
            headers={"Content-Type": "text/plain"},
            allow_redirects=False,
            timeout=5,
        )
        assert r.status_code == 200, f"PUT to promoted primary failed: {r.status_code}"

        stale_served = False
        observed = None
        try:
            r = requests.get(
                f"{fx.clients[0].base_url}/data/zombie-key",
                allow_redirects=False,
                timeout=3,
            )
            observed = (r.status_code, r.text)
            if r.status_code == 200 and r.text == "old-value":
                stale_served = True
        except requests.exceptions.RequestException:
            pass

        conductor.heal_partition()

        assert not stale_served, (
            f"deposed primary served a stale 200 ({observed}) after the healthy side "
            f"installed a new view and committed a newer write — strong consistency "
            f"violation; the old primary must 503 or block, never serve stale data"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"