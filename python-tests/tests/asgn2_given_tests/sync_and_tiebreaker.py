from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger
from time import sleep

METHODS = ["GET", "PUT"]
GET = "GET"
PUT = "PUT"


def check_response(method, client_id, node_id, expected_value, response, causal_error=False, expect_empty_body_on_404=True):
    assert method in METHODS, f"invalid method {method}"
    
    if expected_value is not None:
        assert response.status_code == 200, \
            f"{method} node {node_id} from client {client_id}: expected status {200}, got {response.status_code}"
        assert response.text == expected_value, \
            f"{method} node {node_id} from client {client_id}: expected response text `{expected_value}`, got `{response.text}`"
    else:
        expected_response_status = 404 if not causal_error else 503
        assert response.status_code == expected_response_status, \
            f"{method} node {node_id} from client {client_id}: expected status {expected_response_status}, got {response.status_code}"
        if expect_empty_body_on_404:
            assert response.text == "", \
                f"{method} node {node_id} from client {client_id}: expected empty response text on {expected_response_status}, got `{response.text}`"


def put(client, key, value, client_id, node_id, expected_value, *args, **kwargs):
    r = client.put(node_id, key, value)
    check_response(PUT, client_id, node_id, expected_value, r, *args, **kwargs)
    

def get(client, key, client_id, node_id, expected_value, *args, **kwargs):
    r = client.get(node_id, key)
    check_response(GET, client_id, node_id, expected_value, r, *args, **kwargs)


def wrap_exceptions(inner_test_fn):
    def test_fn(conductor, dir, log):
        try:
            return inner_test_fn(conductor, dir, log)
        except Exception as e:
            import traceback
            # print(f"\033[0;31m{e}\033[0;1m\n{traceback.format_exc()}\033[0m")
            return False, f"\033[0;31m{e}\033[0;1m\n{traceback.format_exc()}\033[0m"
    return test_fn


@wrap_exceptions
def simple_tiebreaker_conflict(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=2) as fx:
        fx.broadcast_view(conductor.get_view())

        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)

        log("\n> TEST SIMPLE TIEBREAKER: (note: *assumes* you are using node id order for tiebreaking!)")

        # silo p0 + p1
        conductor.partition([ 0 ], "p0")
        conductor.partition([ 1 ], "p1")
        
        log("\n> NETWORK TOPOLOGY")
        conductor.describe_cluster()
        
        clients = (c1, c2)
        values  = (0, 1)
        values  = list(map(str, values))
        
        log("\n> Write conflicting values of x=0, x=1 to nodes 0, 1")
        # Conflicting writes: node 0 sees x = 0, node 1 sees x = 1
        for i, (c, value) in enumerate(zip(clients, values)):
            # put conflicting values
            put(c, key="x", value=value, expected_value="", node_id=i, client_id=i)
            
            # sanity check written
            get(c, key="x", expected_value=value, node_id=i, client_id=i)
                    
        # add a 3rd fully indepdentent client
        # (scratch this causal stuff messes this up)
        expected_values = values

        # check that this holds stable after 1 sync cycle under partition
        log("\n> Sanity check holds under network partition after 1 sync period")
        # fx.sleep_for_sync()
        sleep(3)
        
        log("\n> check with fresh client state")
        client_id = 1
        for node_id, expected_value in enumerate(expected_values):
            client_id += 1
            client = KVSMultiClient(conductor)
            get(client, key="x", expected_value=expected_value, node_id=node_id, client_id=client_id)
        # for client_id, c in enumerate(clients):
        #     for node_id, value in enumerate(expected_values):
        #         expected = value if client_id == node_id else None
        #         causal_error = expected is None
        #         get(c, key="x", expected_value=expected, causal_error=causal_error, node_id=node_id, client_id=client_id)
        log("\n> OK")

        log("\n> OK: client values under partition sanity checked")

        # unpartition
        conductor.partition([ 0, 1 ], conductor.base_net_name)
        log("\n> Unpartition network; check nodes have synced with tiebreaker in favor of x=0 on node=0 (ignore this if you are NOT implementing tiebreaker on node id)")
        # fx.sleep_for_sync()
        sleep(3)
        
        # expect that all responses tiebreak to 0, written to node 0
        expected_value = expected_values[0]
        
        log("\n> Test all nodes w/ fresh clients -> x=0")
        for node_id in (0, 1):
            client_id += 1
            client = KVSMultiClient(conductor)
            get(client, key="x", expected_value=expected_value, node_id=node_id, client_id=client_id)
        
        log("\n> Test all nodes w/ original 2 clients (set x=0, x=1 on node 0, node 1) -> no 503 conflicts, x=0")
        for i, c in enumerate(clients):
            for node_id in (0, 1):
                get(c, key="x", expected_value=expected_value, node_id=node_id, client_id=client_id)
        
        log("\n> Done, test passed")
        
        conductor.dump_all_container_logs(dir)
        return True, "ok"


@wrap_exceptions
def simple_cross_partitioned_network_sync(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        fx.broadcast_view(conductor.get_view())
        conductor.partition([0, 1], "p0")
        conductor.partition([1, 2], "p1")
        
        # note: the framework does not let us fully do this
        # (will result in partitions p0: [0] and p1: [1,2] instead)
        # so just hack this directly
        from provided_tests.utils.containers import CONTAINER_ENGINE
        from provided_tests.utils.util import run_cmd_bg
        node = conductor.nodes[1]
        partition_id = "p0"
        net_name = f"kvs_{conductor.group_id}_{conductor.thread_id}_net_{partition_id}"
        run_cmd_bg(
            [
                CONTAINER_ENGINE,
                "network",
                "connect",
                net_name,
                node.name,
            ],
            verbose=True,
            error_prefix=f"failed to connect {node.name} to network {net_name}",
        )
        node.networks.append(net_name)
        conductor.describe_cluster()
        
        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)
        
        log("\n> SET x=1 on node 0, y=2 on node 2")
        log("> nodes are connected only as n0 <-> n1 <-> n2")
        
        put(c1, client_id=0, node_id=0, key="x", value="1", expected_value="")
        put(c2, client_id=1, node_id=2, key="y", value="2", expected_value="")
        client_id = 1
        
        # fx.sleep_for_sync()
        sleep(3)
        
        log("\n> EXPECT that all nodes sync to { x=1, y=2 }")
        for node in (0, 1, 2):
            client = KVSMultiClient(conductor)
            client_id += 1
            get(client, client_id=client_id, node_id=node, key="x", expected_value="1")
            
            client = KVSMultiClient(conductor)
            client_id += 1
            get(client, client_id=client_id, node_id=node, key="y", expected_value="2")
