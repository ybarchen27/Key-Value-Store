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

#asgn2
from .tests.asgn2.test_vc_compare import test_vc_compare
from .tests.asgn2.bob_smells import causal_bob_smells
from .tests.asgn2.get_status_code import get_200_returns_value
from .tests.asgn2.get_status_code import get_200_sets_cookie
from .tests.asgn2.get_status_code import get_404
from .tests.asgn2.get_status_code import get_503_store_behind
from .tests.asgn2.get_status_code import get_503_store_empty
from .tests.asgn2.get_status_code import get_503_then_200_after_sync
from .tests.asgn2.get_ping import get_ping
from .tests.asgn2.get_ping import get_ping_before_view
from .tests.asgn2.get_ping import get_ping_all_nodes
from .tests.asgn2.get_ping import get_ping_within_n_seconds
from .tests.asgn2.get_ping import get_ping_concurrent
from .tests.asgn2.get_ping import get_ping_after_view_change
from .tests.asgn2.test_view import test_put_view_returns_200
from .tests.asgn2.test_view import test_put_view_returns_empty_body
from .tests.asgn2.test_view import test_put_view_accepts_empty_default_shard
from .tests.asgn2.test_view import test_put_view_accepts_multiple_nodes
from .tests.asgn2.test_view import test_put_view_accepts_replacing_previous_view
from .tests.asgn2.put_data_key import test_put_data_allows_empty_key_because_regex_allows_zero_length
from .tests.asgn2.put_data_key import test_put_data_rejects_invalid_key_characters
from .tests.asgn2.put_data_key import test_put_data_rejects_non_ascii_body
from .tests.asgn2.put_data_key import test_put_data_stores_ascii_value_and_returns_cookie
from .tests.asgn2.put_data_key import test_put_data_value_can_be_read_after_stored
from .tests.asgn2.put_data_key import test_put_data_updates_cookie_for_multiple_writes_same_client
from .tests.asgn2.put_data_key import test_put_data_rejects_key_longer_than_128_chars
from .tests.asgn2.get_empty_key import test_put_then_get_empty_key_returns_value
from .tests.asgn2.eventual_consistency_basic import eventual_consistency_basic
from .tests.asgn2.node_crash_tolerance import node_crash_tolerance
from .tests.asgn2.new_node_joins import new_node_joins
from .tests.asgn2.concurrent_writes_converge import concurrent_writes_converge
from .tests.asgn2.cookie_stress import cookie_stress
from .tests.asgn2.should_503_test import should_503_test
from .tests.asgn2.causal_chain_three_clients import causal_chain_three_clients
from .tests.asgn2.kvs_grow import kvs_grow
from .tests.asgn2.max_availability import max_availability
from .tests.asgn2.tricky_causal import tricky_causal
from .tests.asgn2.cc_stress_test_partitioned import cc_stress_test_partitioned
from .tests.asgn2.partitioned_ordering_regressions import (
    same_replica_divergent_history_latest_wins,
    two_sided_partitioned_causal_stress,
)

#asgn2_given

from .tests.asgn2_given_tests.causal_consistency import causal_cons
from .tests.asgn2_given_tests.causal_convergence import causal_convergence
from .tests.asgn2_given_tests.causal_writes import causal_writes
from .tests.asgn2_given_tests.concurrent import concurrent_puts_distinct_keys, concurrent_gets_same_key, concurrent_puts_and_gets_mixed, concurrent_overwrites_same_key
from .tests.asgn2_given_tests.data import (
    put_returns_200, put_overwrite_returns_newer_value, put_durable_before_response,
    put_key_max_length, put_key_129_chars, put_key_all_numeric, put_key_all_alpha,
    put_key_mixed_with_dashes, put_key_empty, put_body_empty, put_body_all_printable_ascii,
    put_body_large, put_body_non_ascii, put_responds_within_5s,
    get_missing_key_returns_404, get_missing_key_body_is_empty, get_after_delete_is_not_tested,
    get_returns_200_after_put, get_returns_correct_value, get_returns_most_recent_value_after_overwrite,
    get_keys_are_independent, get_is_repeatable, get_empty_body_value, get_printable_ascii_value,
    get_large_value, get_key_all_numeric, get_key_all_alpha, get_key_mixed_with_dashes,
    get_key_max_length, get_key_empty, get_key_case_sensitive,
)
from .tests.asgn2_given_tests.eventual_consistency import eventual_cons
from .tests.asgn2_given_tests.ghost import ghost
from .tests.asgn2_given_tests.heal_concurrent import heal_concurrent
from .tests.asgn2_given_tests.heal_not_concurrent import heal_not_concurrent
from .tests.asgn2_given_tests.not_found import not_found
from .tests.asgn2_given_tests.one_client_partitioned import one_client_partitioned
from .tests.asgn2_given_tests.ping import ping_returns_200, ping_returns_empty_body, ping_responds_within_timeout, ping_is_repeatable, ping_concurrent
from .tests.asgn2_given_tests.spam import spam
from .tests.asgn2_given_tests.spam_multi import spam_multi
from .tests.asgn2_given_tests.sync_and_tiebreaker import simple_tiebreaker_conflict, simple_cross_partitioned_network_sync
from .tests.asgn2_given_tests.sync_overwrite import sync_overwrite
from .tests.asgn2_given_tests.view import view_returns_200, view_returns_empty_body, view_responds_within_timeout, view_is_idempotent, view_data_persists_after_view_update
from .tests.asgn2_given_tests.view_change import view_change
from .tests.asgn2_given_tests.write_before_write import write_before_write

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

    #TestCase("asgn1: hello cluster", hello_cluster),
    #TestCase("asgn1: put and get", put_and_get),
    #TestCase("asgn1: updates", update),
    #TestCase("asgn1: not here", not_here),
    #TestCase("asgn1: ping empty body", ping_empty_body),
    #TestCase("asgn1: put empty", put_empty),
    #TestCase("asgn1: key with dash", key_with_dash),
    #TestCase("asgn1: test view", test_view),
    #TestCase("asgn1: test update and get", test_update_and_get),
    #TestCase("asgn1: test max length key", test_max_length_key),
    #TestCase("asgn1: test response time", test_response_time),


    TestCase("asgn2: bob smells", causal_bob_smells),
    TestCase("asgn2: virtual clock compare", test_vc_compare),
    TestCase("asgn2: 200 returns value", get_200_returns_value),
    TestCase("asgn2: 200 sets cookie", get_200_sets_cookie),
    TestCase("asgn2: get 404", get_404),
    TestCase("asgn2: 503 store behind", get_503_store_behind),
    TestCase("asgn2: 503 store empty", get_503_store_empty),
    TestCase("asgn2: get ping", get_ping),
    TestCase("asgn2: get ping before view", get_ping_before_view),
    TestCase("asgn2: get ping all nodes", get_ping_all_nodes),
    TestCase("asgn2: get ping within n seconds", get_ping_within_n_seconds),
    TestCase("asgn2: get ping concurrent", get_ping_concurrent),
    TestCase("asgn2: put view returns 200", test_put_view_returns_200),
    TestCase("asgn2: put view returns empty body", test_put_view_returns_empty_body),
    TestCase("asgn2: put view accepts empty defaultShard", test_put_view_accepts_empty_default_shard),
    TestCase("asgn2: put view accepts multiple nodes", test_put_view_accepts_multiple_nodes),
    TestCase("asgn2: put view accepts replacing previous view", test_put_view_accepts_replacing_previous_view),
    TestCase("asgn2: zero length key for put endpoint", test_put_data_allows_empty_key_because_regex_allows_zero_length),
    TestCase("asgn2: put data key invalid key", test_put_data_rejects_invalid_key_characters),
    TestCase("asgn2: put invalid body content", test_put_data_rejects_non_ascii_body),
    TestCase("asgn2: valid put path", test_put_data_stores_ascii_value_and_returns_cookie),
    TestCase("asgn2: get can retrieve put data", test_put_data_value_can_be_read_after_stored),
    TestCase("asgn2: cookie update for put", test_put_data_updates_cookie_for_multiple_writes_same_client),
    TestCase("asgn2: key max length tests for put", test_put_data_rejects_key_longer_than_128_chars),
    TestCase("asgn2: get empty key", test_put_then_get_empty_key_returns_value),
    TestCase("asgn2: eventual consistency basic", eventual_consistency_basic),
    TestCase("asgn2: node crash tolerance", node_crash_tolerance),
    TestCase("asgn2: new node joins", new_node_joins),
    TestCase("asgn2: concurrent writes converge", concurrent_writes_converge),
    TestCase("asgn2: cookie_stress", cookie_stress),
    TestCase("asgn2: should_503", should_503_test),
    TestCase("asgn2: 503 then 200 after sync", get_503_then_200_after_sync),
    TestCase("asgn2: causal chain three clients", causal_chain_three_clients),
    TestCase("asgn2: kvs grow", kvs_grow),
    TestCase("asgn2: max availability", max_availability),
    TestCase("asgn2: tricky causal", tricky_causal),
    TestCase("asgn2: cc stress test partitioned", cc_stress_test_partitioned),
    TestCase(
        "asgn2: same replica divergent history latest wins",
        same_replica_divergent_history_latest_wins,
    ),
    TestCase(
        "asgn2: two sided partitioned causal stress",
        two_sided_partitioned_causal_stress,
    ),

    # given tests - causal
    TestCase("given: causal consistency", causal_cons),
    TestCase("given: causal convergence", causal_convergence),
    TestCase("given: causal writes", causal_writes),

    # given tests - concurrent
    TestCase("given: concurrent puts distinct keys", concurrent_puts_distinct_keys),
    TestCase("given: concurrent gets same key", concurrent_gets_same_key),
    TestCase("given: concurrent puts and gets mixed", concurrent_puts_and_gets_mixed),
    TestCase("given: concurrent overwrites same key", concurrent_overwrites_same_key),

    # given tests - data (put)
    TestCase("given: put returns 200", put_returns_200),
    TestCase("given: put overwrite returns newer value", put_overwrite_returns_newer_value),
    TestCase("given: put durable before response", put_durable_before_response),
    TestCase("given: put key max length", put_key_max_length),
    TestCase("given: put key 129 chars", put_key_129_chars),
    TestCase("given: put key all numeric", put_key_all_numeric),
    TestCase("given: put key all alpha", put_key_all_alpha),
    TestCase("given: put key mixed with dashes", put_key_mixed_with_dashes),
    TestCase("given: put key empty", put_key_empty),
    TestCase("given: put body empty", put_body_empty),
    TestCase("given: put body all printable ascii", put_body_all_printable_ascii),
    TestCase("given: put body large", put_body_large),
    TestCase("given: put body non ascii", put_body_non_ascii),
    TestCase("given: put responds within 5s", put_responds_within_5s),

    # given tests - data (get)
    TestCase("given: get missing key returns 404", get_missing_key_returns_404),
    TestCase("given: get missing key body is empty", get_missing_key_body_is_empty),
    TestCase("given: get after delete is not tested", get_after_delete_is_not_tested),
    TestCase("given: get returns 200 after put", get_returns_200_after_put),
    TestCase("given: get returns correct value", get_returns_correct_value),
    TestCase("given: get returns most recent value after overwrite", get_returns_most_recent_value_after_overwrite),
    TestCase("given: get keys are independent", get_keys_are_independent),
    TestCase("given: get is repeatable", get_is_repeatable),
    TestCase("given: get empty body value", get_empty_body_value),
    TestCase("given: get printable ascii value", get_printable_ascii_value),
    TestCase("given: get large value", get_large_value),
    TestCase("given: get key all numeric", get_key_all_numeric),
    TestCase("given: get key all alpha", get_key_all_alpha),
    TestCase("given: get key mixed with dashes", get_key_mixed_with_dashes),
    TestCase("given: get key max length", get_key_max_length),
    TestCase("given: get key empty", get_key_empty),
    TestCase("given: get key case sensitive", get_key_case_sensitive),

    # given tests - consistency & sync
    TestCase("given: eventual consistency", eventual_cons),
    TestCase("given: ghost", ghost),
    TestCase("given: heal concurrent", heal_concurrent),
    TestCase("given: heal not concurrent", heal_not_concurrent),
    TestCase("given: sync overwrite", sync_overwrite),
    TestCase("given: simple tiebreaker conflict", simple_tiebreaker_conflict),
    TestCase("given: simple cross partitioned network sync", simple_cross_partitioned_network_sync),
    TestCase("given: write before write", write_before_write),

    # given tests - partitioned/network
    TestCase("given: not found", not_found),
    TestCase("given: one client partitioned", one_client_partitioned),

    # given tests - ping
    TestCase("given: ping returns 200", ping_returns_200),
    TestCase("given: ping returns empty body", ping_returns_empty_body),
    TestCase("given: ping responds within timeout", ping_responds_within_timeout),
    TestCase("given: ping is repeatable", ping_is_repeatable),
    TestCase("given: ping concurrent", ping_concurrent),

    # given tests - spam
    TestCase("given: spam", spam),
    TestCase("given: spam multi", spam_multi),

    # given tests - view
    TestCase("given: view returns 200", view_returns_200),
    TestCase("given: view returns empty body", view_returns_empty_body),
    TestCase("given: view responds within timeout", view_responds_within_timeout),
    TestCase("given: view is idempotent", view_is_idempotent),
    TestCase("given: view data persists after view update", view_data_persists_after_view_update),
    TestCase("given: view change", view_change),
]

def safe_path_name(name):
    return name.replace(":", "-").replace("/", "-").replace("\\", "-")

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
    test_set_dir = os.path.join(base_dir, safe_path_name(test_set))
    os.makedirs(test_set_dir, exist_ok=True)

    test_dir = os.path.join(test_set_dir, safe_path_name(test_name))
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
            logger(f"  - {test.name}: {'passed' if test.score else 'failed'}\n")

    runner.cleanup_environment()


if __name__ == "__main__":
    main()
