<<<<<<<< HEAD:python-tests/tests/asgn1/update.py
from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
========
from ..utils.containers import ClusterConductor
from ..utils.kvs_api import KVSClient, KVSTestFixture
from ..utils.util import Logger
>>>>>>>> 25f8bf96799122e7307efb8bdcebc99276694951:provided_tests/tests/update.py


def update(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        r = client.put("test2", "original")
        assert r.status_code == 200

        r = client.put("test2", "updated")
        assert r.status_code == 200

        conductor.dump_all_container_logs(dir)

        # return score/reason
        return True, "ok"
