import importlib.util as u
import os

from ...utils.containers import ClusterConductor
from ...utils.util import Logger


def _load_server():
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "..", "..", "..", "..", "server.py"),
        os.path.join(os.getcwd(), "server.py"),
        "/mnt/user-data/outputs/server.py",
    ]
    for path in candidates:
        path = os.path.abspath(path)
        if os.path.exists(path):
            spec = u.spec_from_file_location("server_under_test", path)
            mod = u.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod, path
    raise FileNotFoundError("could not locate server.py")


def should_503_test(conductor: ClusterConductor, dir, log: Logger):
    S, path = _load_server()
    log("\n> TEST SHOULD_503 (in-process)")
    log(f"> loaded server from: {path}")

    failures = []

    class Node:
        def __init__(self, node_id):
            self.node_id = node_id
            self.store = {}
            self.my_counter = 0

        def put(self, key, value, cookie_header):
            S.NODE_ID = self.node_id
            cc = S.parse_cookie({"Cookie": cookie_header} if cookie_header else {})
            self.my_counter += 1
            merged_vc = {}
            for seen in cc.values():
                merged_vc = S.vc_merge(merged_vc, seen.get("vc", {}))
            merged_vc[self.node_id] = self.my_counter
            entry = {
                "value": value.encode("ascii"),
                "vc": merged_vc,
                "node": self.node_id,
                "deps": S.expand_context(cc),
            }
            winner = S.choose_winner(self.store.get(key), entry)
            self.store[key] = winner
            S.merge_context_entry(cc, key, {"vc": winner["vc"], "node": winner["node"]})
            return 200, S.make_cookie(cc)

        def get(self, key, cookie_header):
            S.NODE_ID = self.node_id
            cc = S.parse_cookie({"Cookie": cookie_header} if cookie_header else {})
            se = self.store.get(key)
            if S.should_503(cc, key, se):
                return 503, cookie_header, None
            if se is None:
                return 404, cookie_header, None
            S.absorb(cc, key, se)
            return 200, S.make_cookie(cc), se["value"].decode("ascii")

    class Client:
        def __init__(self):
            self.cookie = None

        def _set(self, sc):
            if sc:
                self.cookie = sc.split(";")[0]

        def put(self, node, key, value):
            st, sc = node.put(key, value, self.cookie)
            self._set(sc)
            return st

        def get(self, node, key):
            st, sc, body = node.get(key, self.cookie)
            if st == 200:
                self._set(sc)
            return st, body

    def expect(name, got, want):
        if got == want:
            log(f">   [OK] {name}: got {got}")
        else:
            log(f">   [FAIL] {name}: expected {want}, got {got}")
            failures.append(f"{name}: expected {want} got {got}")

    log("> case 1: no context, empty store -> 404 not 503")
    n0 = Node(0)
    fresh = Client()
    st, _ = fresh.get(n0, "missing")
    expect("no-context empty store", st, 404)

    log("> case 2: bob smells -- saw dependency, empty node returns 503 not 404")
    n0 = Node(0)
    n1 = Node(1)
    alice = Client()
    alice.put(n0, "alice", "bobsmells")
    bob = Client()
    bob.get(n0, "alice")
    bob.put(n1, "bob", "fualice")
    carol = Client()
    st, b = carol.get(n1, "bob")
    expect("carol reads bob from n1", st, 200)
    st, _ = carol.get(n1, "alice")
    expect("carol reads alice from n1 (must 503)", st, 503)

    log("> case 3: stale value -- node holds version older than client saw -> 503")
    n0 = Node(0)
    n1 = Node(1)
    w = Client()
    w.put(n0, "k", "v1")
    w.put(n0, "k", "v2")
    n1.store["k"] = {
        "value": b"v1",
        "vc": {0: 1},
        "node": 0,
        "deps": {},
    }
    st, _ = w.get(n1, "k")
    expect("stale older version on n1 (must 503)", st, 503)

    log("> case 4: up-to-date value -- node holds same/newer version -> 200")
    n0 = Node(0)
    up = Client()
    up.put(n0, "k", "v1")
    st, b = up.get(n0, "k")
    expect("same version returns value", st, 200)
    expect("same version value correct", b, "v1")

    log("> case 5: transitive multi-hop -- X -> Y -> Z, read Z, all 503 from empty node")
    n0 = Node(0)
    n1 = Node(1)
    a = Client()
    a.put(n0, "X", "x")
    a.get(n0, "X")
    a.put(n0, "Y", "y")
    a.get(n0, "Y")
    a.put(n0, "Z", "z")
    reader = Client()
    st, b = reader.get(n0, "Z")
    expect("reader gets Z", b, "z")
    ctx = sorted(S.expand_context(S.parse_cookie({"Cookie": reader.cookie})).keys())
    log(f">   reader context after reading Z = {ctx}")
    for k in ["Z", "Y", "X"]:
        st, _ = reader.get(n1, k)
        expect(f"transitive dep {k} from empty n1 (must 503)", st, 503)

    log("> case 6: unseen key -- client never observed it, empty node -> 404 not 503")
    n0 = Node(0)
    n1 = Node(1)
    s1 = Client()
    s1.put(n0, "seen", "v")
    s1.get(n0, "seen")
    st, _ = s1.get(n1, "neverseen")
    expect("unseen key on empty node (must 404)", st, 404)

    if failures:
        return False, "; ".join(failures)
    return True, "ok"