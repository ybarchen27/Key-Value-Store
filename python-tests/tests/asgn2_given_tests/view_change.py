from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from provided_tests.utils.util import Logger


def view_change(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=3) as fx:
        log("\n> TEST VIEW CHANGE: write to 2 nodes. drop 1, add a new node")

        conductor.partition([0,1], "p01")
        conductor.partition([2], "p2")

        # 0 and 1 can see each other for now
        initial_view = {"defaultShard": conductor.get_partition_view("p01")}
        fx.send_view(0, initial_view)                                                           
        fx.send_view(1, initial_view)

        c1 = KVSMultiClient(conductor)
        c2 = KVSMultiClient(conductor)

        r = c1.put(0, "x", "A")
        assert r.status_code == 200, f"expected 200 for put x on n0, got {r.status_code}"
        r = c2.put(1, "x", "B")
        assert r.status_code == 200, f"expected 200 for put x on n1, got {r.status_code}"
        r = c1.put(1, "y", "C")
        assert r.status_code == 200, f"expected 200 for put y on n1, got {r.status_code}"

        # wait for a and b to converge
        fx.sleep_for_sync()

        # drop 1, add 2
        conductor.partition([0, 2], "p02")
        conductor.partition([1], "isolate")

        new_view = {"defaultShard": conductor.get_partition_view("p02")}                        
        fx.send_view(0, new_view)                                                               
        fx.send_view(2, new_view)

        r = c1.put(0, "x", "D")
        assert r.status_code == 200, f"expected 200 for put x on n0, got {r.status_code}"
        r = c2.put(2, "z", "E")
        assert r.status_code == 200, f"expected 200 for put z on n2, got {r.status_code}"
        r = c2.put(2, "y", "F")
        assert r.status_code == 200, f"expected 200 for put y on n2, got {r.status_code}"

        # let a and c converge
        fx.sleep_for_sync()

        # make sure that cookies dont influence erorr code (if there is one) with fresh state
        fresh0 = KVSMultiClient(conductor)                                              
        fresh2 = KVSMultiClient(conductor) 

        for key, expected in (("x", "D"), ("y", "F"), ("z", "E")):                      
            r0 = fresh0.get(0, key)                                                   
            r2 = fresh2.get(2, key)                                                     
                                                                                    
            assert r0.status_code == 200, f"expected 200 for {key} on n0, got {r0.status_code}"
            assert r2.status_code == 200, f"expected 200 for {key} on n2, got {r2.status_code}"
            assert r0.text == expected, f"expected '{expected}' for {key} on n0, got '{r0.text}'"
            assert r2.text == expected, f"expected '{expected}' for {key} on n2, got '{r2.text}'"
        
        conductor.dump_all_container_logs(dir)                                          
        return True, "ok"     


