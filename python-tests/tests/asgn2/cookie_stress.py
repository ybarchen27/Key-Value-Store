import importlib.util as u
import os

from ...utils.containers import ClusterConductor
from ...utils.util import Logger

LIMIT = 4096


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
    raise FileNotFoundError("could not locate server.py to import cookie helpers")


def cookie_stress(conductor: ClusterConductor, dir, log: Logger):
    S, path = _load_server()
    log("\n> TEST COOKIE STRESS (in-process, against spec worst case)")
    log(f"> loaded server from: {path}")

    failures = []

    def expand_keys(cookie_value):
        return set(S.expand_context(S.parse_cookie({"Cookie": cookie_value})).keys())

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
            self.peak = 0

        def _set(self, set_cookie):
            if set_cookie:
                self.peak = max(self.peak, len(set_cookie.encode("utf-8")))
                self.cookie = set_cookie.split(";")[0]

        def put(self, node, key, value):
            st, sc = node.put(key, value, self.cookie)
            self._set(sc)
            return st

        def get(self, node, key):
            st, sc, body = node.get(key, self.cookie)
            if st == 200:
                self._set(sc)
            return st, body

    def check(name, peak, observed=None, ctx=None):
        ok = peak <= LIMIT
        detail = f"peak={peak}B ({int(peak / LIMIT * 100)}% of {LIMIT})"
        if observed is not None and ctx is not None:
            missing = observed - ctx
            detail += f" keys={len(ctx)}/{len(observed)}"
            if missing:
                ok = False
                detail += f" MISSING={sorted(missing)[:5]}"
        log(f">   [{'OK' if ok else 'FAIL'}] {name}: {detail}")
        if not ok:
            failures.append(f"{name}: {detail}")

    n = Node(0)
    c = Client()
    keys = [f"k{i}" for i in range(50)]
    for i, k in enumerate(keys):
        c.put(n, k, f"v{i}")
    for k in keys:
        c.get(n, k)
    check("A 50 short keys deep chain", c.peak, set(keys), expand_keys(c.cookie))

    n = Node(0)
    c = Client()
    bkeys = []
    total = 0
    i = 0
    while total < 1000:
        base = f"key-{i}-"
        name = base + ("a" * (120 - len(base)))
        if total + len(name) > 1000:
            remaining = 1000 - total
            if remaining < 5:
                break
            name = (f"z{i}-" + "b" * remaining)[:remaining]
        bkeys.append(name)
        total += len(name)
        i += 1
    for j, k in enumerate(bkeys):
        c.put(n, k, f"v{j}")
    for k in bkeys:
        c.get(n, k)
    check(f"B {len(bkeys)} keys {sum(len(k) for k in bkeys)}B names chain",
          c.peak, set(bkeys), expand_keys(c.cookie))

    n = Node(0)
    c = Client()
    ckeys = [(f"key{i:02d}-" + "x" * 20)[:20] for i in range(50)]
    ckeys = [k.ljust(20, "x") for k in ckeys]
    for j, k in enumerate(ckeys):
        c.put(n, k, f"v{j}")
    for k in ckeys:
        c.get(n, k)
    check(f"C 50 keys {sum(len(k) for k in ckeys)}B names both caps",
          c.peak, set(ckeys), expand_keys(c.cookie))

    ctx = {}
    dkeys = [(f"k{i:02d}" + "x" * 16)[:20] for i in range(50)]
    for i, k in enumerate(dkeys):
        ctx[k] = {"vc": {0: 9999, 1: 9999}, "node": i % 2}
    cookie = S.make_cookie(ctx)
    size = len(cookie.encode("utf-8"))
    reparsed = set(S.parse_cookie({"Cookie": cookie.split(';')[0]}).keys())
    check("D 2-node full-width vcs 50 keys 1000B names", size, set(dkeys), reparsed)

    ctx = {}
    ekeys = [(f"k{i:02d}" + "y" * 16)[:20] for i in range(50)]
    for i, k in enumerate(ekeys):
        ctx[k] = {"vc": {0: i + 1, 1: i + 2}, "node": i % 2}
    cookie = S.make_cookie(ctx)
    size = len(cookie.encode("utf-8"))
    reparsed = S.parse_cookie({"Cookie": cookie.split(";")[0]})
    lost = set(ctx) - set(reparsed)
    vc_ok = all(
        S.normalize_vc(reparsed[k]["vc"]) == S.normalize_vc(ctx[k]["vc"]) and
        reparsed[k]["node"] == ctx[k]["node"]
        for k in ctx if k in reparsed
    )
    e_ok = size <= LIMIT and not lost and vc_ok
    log(f">   [{'OK' if e_ok else 'FAIL'}] E 50-key roundtrip integrity: "
        f"peak={size}B ({int(size / LIMIT * 100)}% of {LIMIT}) lost={len(lost)} vc_ok={vc_ok}")
    if not e_ok:
        failures.append(f"E roundtrip: size={size} lost={len(lost)} vc_ok={vc_ok}")

    if failures:
        return False, "; ".join(failures)
    return True, "ok"