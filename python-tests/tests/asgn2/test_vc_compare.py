from ...utils.containers import ClusterConductor
from ...utils.kvs_api import KVSClient, KVSTestFixture
from ...utils.util import Logger
from server import vc_compare

def test_vc_compare(conductor: ClusterConductor, dir, log: Logger):


    #tests vc_compare() makes sure it give the exepect results depdning on values

    assert vc_compare({0: 1, 1: 1}, {0: 1, 1: 1}) == "equal"

    assert vc_compare({0: 1, 1: 0}, {0: 1, 1: 1}) == "before"

    assert vc_compare({0: 1, 1: 1}, {0: 1, 1: 0}) == "after"

    assert vc_compare({0: 2, 1: 0}, {0: 1, 1: 2}) == "concurrent"

    # missing keys — if the node is not in dictionary should default to value 0
    assert vc_compare({0: 1}, {0: 1, 1: 0}) == "equal"
    assert vc_compare({0: 1}, {0: 2}) == "before"
    assert vc_compare({}, {0: 1}) == "before"
    assert vc_compare({}, {}) == "equal"

    return True, "ok"