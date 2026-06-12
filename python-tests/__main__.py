#!/usr/bin/env python3

"""
HW1: TEST SCRIPT

Put this in the same directory as your Dockerfile.
Then, run it with `python3 test.py`.

This will build your image, create a container, then run tests to make sure it conforms to the spec.
If any test fails, it will explain what went wrong.

You may add your own tests by adding to the `tests` variable.
"""

import argparse
import os
import re
import sys
from datetime import datetime

#asgn1
from .tests.asgn1.hello import hello_cluster
from .tests.asgn1.put_and_get import put_and_get
from .tests.asgn1.update import update
from .tests.asgn1.not_here import not_here
from .tests.asgn1.ping_empty_body import ping_empty_body
from .tests.asgn1.put_empty import put_empty
from .tests.asgn1.key_with_dash import key_with_dash
from .tests.asgn1.test_view import test_view
from .tests.asgn1.test_update_and_get import test_update_and_get
from .tests.asgn1.test_max_length_key import test_max_length_key
from .tests.asgn1.test_reponse_time import test_response_time

#asgn3
from .tests.asgn3.test_503_recovers_after_view_change import test_503_recovers_after_view_change
from .tests.asgn3.test_healthy_view_change import test_healthy_view_change 
from .tests.asgn3.test_new_node_gets_state import test_new_node_gets_state
from .tests.asgn3.test_no_double_redirect import test_no_double_redirect
from .tests.asgn3.test_ping_all_nodes import test_ping_all_nodes
from .tests.asgn3.test_ping_node_detects_dead_primary import test_ping_node_detects_dead_primary
from .tests.asgn3.test_ping_node_detects_partitioned_primary import test_ping_node_detects_partitioned_primary
from .tests.asgn3.test_primary_serves_gets_when_partitioned import test_primary_serves_gets_when_partitioned
from .tests.asgn3.test_put_view_endpoint import test_put_view_accepts_wrapped_view
from .tests.asgn3.test_put_view_endpoint import test_put_view_installs_direct_view
from .tests.asgn3.test_put_view_endpoint import test_put_view_rejects_malformed_body
from .tests.asgn3.test_put_view_endpoint import test_put_view_updates_primary_after_view_change
from .tests.asgn3.test_put_replicates_to_backup import test_put_replicates_to_backup
from .tests.asgn3.test_replicate_skips_dead_backup import test_replicate_skips_dead_backup
from .tests.asgn3.test_sequential_writes_return_latest import test_sequential_writes_return_latest
from .tests.asgn3.test_view_ip_change import test_view_ip_change

from .tests.asgn4.test_multishard_view_install import test_multishard_view_install
from .tests.asgn4.test_keys_distributed_across_shards import test_keys_distributed_across_shards
from .tests.asgn4.test_get_redirects_to_owning_shard import test_get_redirects_to_owning_shard
from .tests.asgn4.test_shard_isolation_under_partition import test_shard_isolation_under_partition
from .tests.asgn4.test_within_shard_replication_failover import test_within_shard_replication_failover
from .tests.asgn4.test_efficient_rekey_consistent_hashing import test_efficient_rekey_consistent_hashing
from .tests.asgn4.test_view_accepts_arbitrary_shard_names import test_view_accepts_arbitrary_shard_names
from .tests.asgn4.test_put_completes_when_backup_crashed import test_put_completes_when_backup_crashed
from .tests.asgn4.test_put_completes_when_backup_partitioned import test_put_completes_when_backup_partitioned
from .tests.asgn4.test_put_redirects_to_owning_shard import test_put_redirects_to_owning_shard
from .tests.asgn4.test_writes_not_wedged_after_backup_crash import test_writes_not_wedged_after_backup_crash
from .tests.asgn4.test_missing_key_redirects_to_owning_shard import test_missing_key_redirects_to_owning_shard
from .tests.asgn4.test_old_owner_redirects_after_rekey import test_old_owner_redirects_after_rekey
from .tests.asgn4.PUT_data_before_PUT_view_should_return_500 import test_put_data_before_view_returns_500
from .tests.asgn4.test_efficient_rekey_shard_removal import test_efficient_rekey_on_shard_removal
from .tests.asgn4.test_node_moves_between_shards import test_node_moves_between_shards
from .tests.asgn4.test_replication_is_synchronous import test_replication_is_synchronous
from .tests.asgn4.test_new_node_onboarding import test_new_node_onboarding
from .tests.asgn4.test_deposed_primary_no_stale_reads import test_deposed_primary_no_stale_reads
from .tests.asgn4.test_shard_removal_during_partition_no_data_loss import test_shard_removal_during_partition_no_data_loss

#utils
from .utils.containers import ClusterConductor, ContainerBuilder
from .utils.test_case import TestCase
from .utils.util import Logger, global_logger, log

# test functions
# TODO: for parallel test runs, use generated group id
CONTAINER_IMAGE_ID = "kvstore-hw3-test"
TEST_GROUP_ID = "hw3"


# run test set
tests = [
    #TestCase("hello cluster", hello_cluster),
    #TestCase("put and get", put_and_get),
    #TestCase("updates", update),
    #TestCase("not here", not_here),
    #TestCase("ping empty body", ping_empty_body),
    #TestCase("put empty", put_empty),
    #TestCase("key with dash", key_with_dash),
    #TestCase("test view", test_view),
    #TestCase("test update and get", test_update_and_get),
    #TestCase("test max length key", test_max_length_key),
    #TestCase("test response time", test_response_time),

    #TestCase("test 503 recovers after view change", test_503_recovers_after_view_change),
    #TestCase("test healthy view change", test_healthy_view_change),
    #TestCase("test new node gets state", test_new_node_gets_state),
    #TestCase("test no double redirect", test_no_double_redirect),
    #TestCase("test ping all nodes", test_ping_all_nodes),
    #TestCase("test ping node detects dead primary", test_ping_node_detects_dead_primary),
    #TestCase("test ping node detects partitioned primary", test_ping_node_detects_partitioned_primary),
    #TestCase("test primary serves gets when partitioned", test_primary_serves_gets_when_partitioned),
    #TestCase("test PUT view installs direct view", test_put_view_installs_direct_view),
    #TestCase("test PUT view accepts wrapped view", test_put_view_accepts_wrapped_view),
    #TestCase("test PUT view rejects malformed body", test_put_view_rejects_malformed_body),
    #TestCase("test PUT view updates primary after view change", test_put_view_updates_primary_after_view_change),
    #TestCase("test put replicates to backup", test_put_replicates_to_backup),
    #TestCase("test replicate skips dead backup", test_replicate_skips_dead_backup),
    #TestCase("test sequential writes return latest", test_sequential_writes_return_latest),
    #TestCase("test view ip change", test_view_ip_change),

    TestCase("put data only in primary node in own shard", test_put_redirects_to_owning_shard),
    TestCase("test multishard view install", test_multishard_view_install),
    TestCase("test keys distributed across shards", test_keys_distributed_across_shards),
    TestCase("test get redirects to owning shard", test_get_redirects_to_owning_shard),
    TestCase("test shard isolation under partition", test_shard_isolation_under_partition),
    TestCase("test within shard replication failover", test_within_shard_replication_failover),
    TestCase("test efficient rekey consistent hashing", test_efficient_rekey_consistent_hashing),
    TestCase("test put_data_key before put view return 500", test_put_data_before_view_returns_500),
    TestCase("test view accepts arbitrary shard names", test_view_accepts_arbitrary_shard_names),
    TestCase("test put completes when backup crashed", test_put_completes_when_backup_crashed),
    TestCase("test put completes when backup partitioned", test_put_completes_when_backup_partitioned),
    TestCase("test writes not wedged after backup crash", test_writes_not_wedged_after_backup_crash),
    TestCase("test missing key redirects to owning shard", test_missing_key_redirects_to_owning_shard),
    TestCase("test old owner redirects after rekey", test_old_owner_redirects_after_rekey),
    TestCase("test efficient rekey on shard removal", test_efficient_rekey_on_shard_removal),
    TestCase("test node moves between shards", test_node_moves_between_shards),
    TestCase("test replication is synchronous", test_replication_is_synchronous),
    TestCase("test new node onboarding", test_new_node_onboarding),
    TestCase("test deposed primary no stale reads", test_deposed_primary_no_stale_reads),
    TestCase("test shard removal during partition no data loss", test_shard_removal_during_partition_no_data_loss),
]


class TestRunner:
    def __init__(
        self,
        project_dir: str,
        debug_output_dir: str,
        group_id=TEST_GROUP_ID,
        thread_id="0",
    ):
        self.project_dir = project_dir
        self.debug_output_dir = debug_output_dir
        # builder to build container image
        self.builder = ContainerBuilder(
            project_dir=project_dir, image_id=CONTAINER_IMAGE_ID
        )
        # network manager to mess with container networking
        self.conductor = ClusterConductor(
            group_id=group_id,
            thread_id=thread_id,
            base_image=CONTAINER_IMAGE_ID,
            external_port_base=9000,
            log=global_logger(),
        )

    def prepare_environment(self, build: bool = True) -> None:
        log("\n-- prepare_environment --")
        # build the container image
        if build:
            self.builder.build_image(log=global_logger())
        else:
            log("Skipping build")

        # aggressively clean up anything kvs-related
        # NOTE: this disallows parallel run processes, so turn it off for that
        self.conductor.cleanup_hanging(group_only=True)

    def cleanup_environment(self) -> None:
        log("\n-- cleanup_environment --")
        # destroy the cluster
        self.conductor.destroy_cluster()
        # aggressively clean up anything kvs-related
        self.conductor.cleanup_hanging(group_only=True)


timestamp = datetime.now().strftime("test_results/%Y_%m_%d_%H-%M-%S")
DEBUG_OUTPUT_DIR = os.path.join(os.getcwd(), timestamp)
os.makedirs(DEBUG_OUTPUT_DIR, exist_ok=True)
log(f"Debug output will be saved in: {DEBUG_OUTPUT_DIR}")


def create_test_dir(base_dir: str, test_set: str, test_name: str) -> str:
    test_set_dir = os.path.join(base_dir, test_set)
    os.makedirs(test_set_dir, exist_ok=True)
    test_dir = os.path.join(test_set_dir, test_name)
    os.makedirs(test_dir, exist_ok=True)
    return test_dir


"""
TEST SET: this list the test cases to run
add more tests by appending to this list
"""


TEST_SET = tests

FAIL_FAST = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--no-build",
        action="store_false",
        dest="build",
        help="skip building the container image",
    )
    parser.add_argument(
        "--run-all",
        action="store_true",
        help="run all tests instead of stopping at first failure. Note: this is currently broken due to issues with cleanup code",
    )
    parser.add_argument(
        "--group-id",
        default=TEST_GROUP_ID,
        help="Group Id (prepended to docker containers & networks) (useful for running two versions of the test suite in parallel)",
    )
    parser.add_argument(
        "--port-offset", type=int, default=1000, help="port offset for each test"
    )
    parser.add_argument("filter", nargs="?", help="filter tests by name")
    args = parser.parse_args()

    project_dir = os.getcwd()
    runner = TestRunner(
        project_dir=project_dir,
        debug_output_dir=DEBUG_OUTPUT_DIR,
        group_id=args.group_id,
        thread_id="0",
    )
    runner.prepare_environment(build=args.build)

    if args.filter is not None:
        test_filter = args.filter
        log(f"filtering tests by: {test_filter}")
        global TEST_SET
        TEST_SET = [t for t in TEST_SET if re.compile(test_filter).match(t.name)]

    if args.run_all:
        global FAIL_FAST
        FAIL_FAST = False

    log("\n== RUNNING TESTS ==")
    run_tests = []

    def run_test(test: TestCase, gid: str, thread_id: str, port_offset: int):
        log(f"\n== TEST: [{test.name}] ==\n")
        test_set_name = test.name.lower().split("_")[0]
        test_dir = create_test_dir(DEBUG_OUTPUT_DIR, test_set_name, test.name)
        log_file_path = os.path.join(test_dir, f"{test.name}.log")

        with open(log_file_path, "w") as log_file:
            log_file.write(f"Logs for test {test.name}\n")

            logger = Logger(files=(log_file, sys.stderr))
            conductor = ClusterConductor(
                group_id=gid,
                thread_id=f"{thread_id}",
                base_image=CONTAINER_IMAGE_ID,
                external_port_base=9000 + port_offset,
                log=logger,
            )
            score, reason = test.execute(conductor, test_dir, log=logger)

            # Save logs or any other output to test_dir
            run_tests.append(test)
            logger("\n")
            if score:
                logger(f" PASSED {test.name}")
            else:
                logger(f" FAILED {test.name}: {reason}")
            return score

    print("Running tests sequentially")
    for test in TEST_SET:
        if not run_test(test, gid=args.group_id, thread_id="0", port_offset=0):
            if not args.run_all:
                print("--run-all not set, stopping at first failure")
                break

    summary_log = os.path.join(DEBUG_OUTPUT_DIR, "summary.log")
    with open(summary_log, "w") as log_file:
        logger = Logger(files=(log_file, sys.stderr))
        logger("\n== TEST SUMMARY ==\n")
        for test in run_tests:
            logger(f"  - {test.name}: {'yes' if test.score else 'no'}\n")

    runner.cleanup_environment()


if __name__ == "__main__":
    main()
