import json
import time
import requests

from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSTestFixture
from ...utils.util import Logger


def _routed_put(fx, primary_ids, key, value):
    last = None
    for pid in primary_ids:
        r = requests.put(
            f"{fx.clients[pid].base_url}/data/{key}",
            data=value,
            headers={"Content-Type": "text/plain"},
            allow_redirects=False,
            timeout=5,
        )
        last = r
        if r.status_code == 200:
            return pid, r
    return None, last


def _routed_get(fx, primary_ids, key):
    last = None
    for pid in primary_ids:
        r = requests.get(
            f"{fx.clients[pid].base_url}/data/{key}",
            allow_redirects=False,
            timeout=5,
        )
        last = r
        if r.status_code in (200, 404):
            return pid, r
    return None, last


def test_shard_removal_during_partition_no_data_loss(
    conductor: ClusterConductor, dir, log: Logger
):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        full = conductor.get_view()
        by_id = {n["id"]: n for n in full["defaultShard"]}

        before_view = {
            "s0": [by_id[0]],
            "s1": [by_id[1]],
            "s2": [by_id[2]],
        }
        for i in range(3):
            assert fx.clients[i].send_view(before_view).status_code == 200, (
                f"node {i} /view (before) failed"
            )
        time.sleep(1)

        keys = {f"loss-{i}": f"value-{i}" for i in range(60)}
        for k, v in keys.items():
            owner, r = _routed_put(fx, [0, 1, 2], k, v)
            assert owner is not None, f"PUT '{k}' not accepted by any shard"

        r = requests.get(f"{fx.clients[2].base_url}/internal/keys", timeout=5)
        assert r.status_code == 200
        node2_keys = set(json.loads(r.text).keys()) & set(keys)
        assert node2_keys, (
            "no keys landed on s2 — ring distribution skewed, test cannot proceed"
        )

        conductor.partition_nodes([0, 1], [2])

        after_view = {
            "s0": [by_id[0]],
            "s1": [by_id[1]],
        }
        for i in range(3):
            rv = fx.clients[i].send_view(after_view)
            assert rv.status_code == 200, (
                f"node {i} /view (removal during partition) failed: {rv.status_code}"
            )

        conductor.heal_partition()
        time.sleep(1)

        for i in range(3):
            rv = fx.clients[i].send_view(after_view)
            assert rv.status_code == 200, (
                f"node {i} /view (rebroadcast after heal) failed: {rv.status_code}"
            )
        time.sleep(2)

        missing = []
        wrong = []
        for k, v in keys.items():
            owner, r = _routed_get(fx, [0, 1], k)
            if r is None or r.status_code != 200:
                missing.append(k)
            elif r.text != v:
                wrong.append(k)

        assert not missing, (
            f"{len(missing)}/{len(keys)} keys unreachable after removing s2 during a "
            f"partition ({len(set(missing) & node2_keys)} of them lived on s2): "
            f"{sorted(missing)[:5]} — data handed off during the partitioned view "
            f"change was lost or never re-pushed after healing"
        )
        assert not wrong, (
            f"{len(wrong)} keys have wrong values after recovery: {sorted(wrong)[:5]}"
        )

        conductor.dump_all_container_logs(dir)

    return True, "ok"