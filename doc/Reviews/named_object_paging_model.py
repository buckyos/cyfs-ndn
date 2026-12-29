"""Reproduce the named-object paging examples with Python 3, without dependencies.

Run python3 doc/Reviews/named_object_paging_model.py from cyfs-ndn.
Add --random-keys to measure one million sorted hexadecimal keys as well.
Add --prolly to print the prefix tree beside trees whose pages end where a hash of the key
says so, for the same keys. Give page sizes after it, such as --prolly 32 128. Each size is
built four ways: plain, with page sizes kept even, with short index keys, and with both.
Counts cover serialized page bodies. The map descriptor is measured separately.
"""

import argparse
import hashlib
import json
import math
import sys
from collections import Counter
from functools import partial
from itertools import islice
from os.path import commonprefix
from random import Random


def jcs(value):
    # This model only uses ASCII field names, strings, and small integer literals.
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def obj_id(kind, body):
    return kind + ":" + hashlib.sha256(body).hexdigest()


def edge(key, depth):
    return key[depth] if depth < len(key) else -1


def groups(key_at, start, stop, depth):
    """Find equal-byte runs by binary search on sorted keys."""
    while start < stop:
        byte = edge(key_at(start), depth)
        lo, hi = start + 1, stop
        while lo < hi:
            mid = (lo + hi) // 2
            if edge(key_at(mid), depth) == byte:
                lo = mid + 1
            else:
                hi = mid
        yield byte, start, lo
        start = lo


def build(count, item_at, target=0, emit=None):
    """item_at(i) returns a distinct key and its ID in UTF-8 byte order.

    Keep one leaf, pending child descriptors, and the selected path in memory.
    """
    totals = Counter()
    path = []

    def key_at(index):
        return item_at(index)[0].encode("utf-8")

    def page(start, stop, depth=1):
        n = stop - start
        if n <= 256:
            items = [item_at(i) for i in range(start, stop)]
            # Two brackets and n-1 commas add n+1 bytes for a nonempty array.
            w = len(jcs(items)) - 1 if n else 0
        if n <= 256 and w <= 30720:
            record = dict(v=1, kind="leaf", n=str(n), w=str(w), items=items)
        else:
            if n == 1 or key_at(start) == key_at(stop - 1):
                raise ValueError("unsplittable page, check key size and uniqueness")
            prefix = commonprefix([key_at(start), key_at(stop - 1)])
            kids = []
            w = 0
            for byte, lo, hi in groups(key_at, start, stop, len(prefix)):
                child, weight = page(lo, hi, depth + 1)
                kids.append([byte, child, str(hi - lo), str(weight)])
                w += weight
            record = dict(v=1, kind="branch", n=str(n), w=str(w),
                          p=prefix.hex(), kids=kids)
        body = jcs(record)
        name = obj_id("cypage", body)
        assert len(body) <= (32768 if record["kind"] == "leaf" else 65536)
        if emit:
            emit(name, body)
        totals[record["kind"]] += 1
        totals["bytes"] += len(body)
        # Every key under a page reads that page once when it is looked up.
        totals["read"] += len(body) * n
        totals["hops"] += n
        totals["deep"] = max(totals["deep"], depth)
        if start <= target < stop or n == 0:
            path.append((name, body))
        return name, w

    root, _ = page(0, count)
    descriptor = jcs(dict(v=1, tree=root))
    return obj_id("cymap2", descriptor), descriptor, totals, path[::-1]


def key_hash(level, key):
    digest = hashlib.sha256(bytes([level]) + key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big")


def shorten(before, first):
    """The shortest prefix of first that sorts after before."""
    return first[:len(commonprefix([before, first])) + 1]


def prolly_build(count, item_at, target=0, emit=None, fanout=128, even=0, short=False):
    """Build the same map as build(), with page ends chosen by a hash of the key.

    A level whose rows all fit one page is that page, and the highest such page is the root.
    Otherwise a page ends after a row whose key hash falls under a threshold, or before a row
    that would break a size limit. An index page takes two children before it may end.
    The result depends only on the keys and values.

    even=0: the threshold is fixed and one row in fanout ends a page, so page sizes spread
    widely. An index row is [last key under the child, child, n, w].
    even=k: the threshold rises as the page fills. Page sizes follow a Weibull distribution of
    shape k whose mean is fanout/256 of a full page, counted in rows or in weight, whichever is
    fuller. A real format would fix the thresholds in a table: floats are enough for a model.
    short: an index row starts with a lower bound instead, the shortest string that sorts after
    every key before the child and not after the child's first key.
    Keep one page of rows per level and the selected path in memory.
    """
    totals = Counter()
    path = []
    # Per level: [rows, their weight, whether the level outgrew one page, last key closed].
    # A row is (key or bound, id, n, w, first item, end item, weight of the row,
    # first key under it, last key under it).
    levels = []
    scale = fanout / 256 / math.gamma(1 + 1 / even) if even else 0

    def limit(level):
        return 30720 if level == 0 else 61440

    def fill(level):
        return max(len(levels[level][0]) / 256, levels[level][1] / limit(level))

    def close(level):
        rows = levels[level][0]
        levels[level][:2] = [], 0
        n = sum(row[2] for row in rows)
        w = sum(row[3] for row in rows)
        if level == 0:
            record = dict(v=1, kind="leaf", n=str(n), w=str(w),
                          items=[row[:2] for row in rows])
        else:
            record = dict(v=1, kind="index-low" if short else "index", n=str(n), w=str(w),
                          kids=[[row[0], row[1], str(row[2]), str(row[3])] for row in rows])
        body = jcs(record)
        name = obj_id("cypage", body)
        assert len(body) <= (32768 if level == 0 else 65536)
        if emit:
            emit(name, body)
        totals["leaf" if level == 0 else "index"] += 1
        totals["bytes"] += len(body)
        totals["read"] += len(body) * n
        totals["hops"] += n
        start, stop, first, last = (rows[0][4], rows[-1][5], rows[0][7], rows[-1][8]) \
            if rows else (0, 0, "", "")
        if start <= target < stop or n == 0:
            path.append((name, body))
        before, levels[level][3] = levels[level][3], last
        bound = last if not short else "" if before is None else shorten(before, first)
        weight = len(jcs([bound, name, str(n), str(w)])) + 1
        return bound, name, n, w, start, stop, weight, first, last

    def cut(level):
        add(level + 1, close(level))

    def feed(level, row):
        state = levels[level]
        if len(state[0]) == 256 or state[1] + row[6] > limit(level):
            cut(level)
        before = fill(level) if even else 0
        state[0].append(row)
        state[1] += row[6]
        if level and len(state[0]) < 2:
            return
        if even:
            stay = math.exp((before / scale) ** even - (fill(level) / scale) ** even)
            ends = key_hash(level, row[0]) < (1 - stay) * 2 ** 64
        else:
            ends = key_hash(level, row[0]) % fanout == 0
        if ends:
            cut(level)

    def add(level, row):
        if level == len(levels):
            levels.append([[], 0, False, None])
        state = levels[level]
        if state[2]:
            feed(level, row)
            return
        state[0].append(row)
        state[1] += row[6]
        if len(state[0]) > 256 or state[1] > limit(level):
            # The rows held so far no longer fit one page: cut them, and all later rows.
            held = state[0]
            state[:3] = [], 0, True
            for row in held:
                feed(level, row)

    for i in range(count):
        key, value = item_at(i)
        w = len(jcs([key, value])) + 1
        add(0, (key, value, 1, w, i, i + 1, w, key, key))
    if not levels:
        levels.append([[], 0, False, None])
    level = 0
    while levels[level][2]:
        if levels[level][0]:
            cut(level)
        level += 1
    root = close(level)[1]
    totals["deep"] = level + 1
    descriptor = jcs(dict(v=1, tree=root))
    return obj_id("cymap2", descriptor), descriptor, totals, path[::-1]


def prolly_items(pages, name):
    """Yield the pairs under a hash-cut page in order, checking each child's descriptor."""
    node = json.loads(pages[name])
    if node["kind"] == "leaf":
        yield from map(tuple, node["items"])
        return
    before = None
    for key, child, n, _ in node["kids"]:
        rows = list(prolly_items(pages, child))
        assert len(rows) == int(n)
        if node["kind"] == "index":
            assert key == rows[-1][0]
        elif before is not None:
            assert key == shorten(before, rows[0][0]) and before < key <= rows[0][0]
        before = rows[-1][0]
        yield from rows


def find(pages, name, key):
    """Walk from a root page to the value of a key that is present."""
    while True:
        node = json.loads(pages[name])
        name = entry(node, key)[1]
        if node["kind"] == "leaf":
            return name


def sample(i):
    return f"{i:028d}.bin", f"cyfile:{i:064x}"


def entry(node, key):
    if node["kind"] == "leaf":
        return next(row for row in node["items"] if row[0] == key)
    if node["kind"] == "index":  # a row carries the last key under its child
        return next(row for row in node["kids"] if row[0].encode() >= key.encode())
    if node["kind"] == "index-low":  # a row carries a lower bound of its child
        return [row for row in node["kids"] if row[0].encode() <= key.encode()][-1]
    prefix = bytes.fromhex(node["p"])
    assert key.encode().startswith(prefix)
    byte = edge(key.encode(), len(prefix))
    return next(row for row in node["kids"] if row[0] == byte)


def lookup(path, key):
    expected = path[0][0]
    for name, body in path:
        assert name == expected
        expected = entry(json.loads(body), key)[1]
    return expected


def scan(pages, root, limit, after=None, lo=b"", hi=None):
    """Read a logical page of a known-good tree, using only the supplied pages."""
    start = after.encode() if after is not None else None

    def walk(name):
        body = pages[name]  # A missing page interrupts the scan.
        assert obj_id("cypage", body) == name
        node = json.loads(body)
        if node["kind"] == "leaf":
            for key, value in node["items"]:
                k = key.encode()
                if hi is not None and k >= hi:
                    break
                if k >= lo and (start is None or k > start):
                    yield key, value
            return
        prefix = bytes.fromhex(node["p"])
        for byte, child, _, _ in node["kids"]:
            first = prefix if byte == -1 else prefix + bytes([byte])
            if hi is not None and first >= hi:
                break
            if byte == -1:
                if first < lo or (start is not None and first <= start):
                    continue
            elif any(x is not None and first < x and not x.startswith(first)
                     for x in (lo, start)):
                continue
            yield from walk(child)

    assert limit > 0
    rows = list(islice(walk(root), limit + 1))
    return rows[:limit], rows[limit - 1][0] if len(rows) > limit else None


def replace_value(path, key, old, new):
    """Rewrite a leaf and its ancestors without changing any entry weights."""
    assert len(old) == len(new) and old != new
    written = 0
    for name, body in reversed(path):
        assert obj_id("cypage", body) == name
        node = json.loads(body)
        row = entry(node, key)
        assert row[1] == old
        row[1] = new
        updated = jcs(node)
        old, new = name, obj_id("cypage", updated)
        assert old != new and len(body) == len(updated)
        written += len(updated)
    descriptor = jcs(dict(v=1, tree=new))
    return obj_id("cymap2", descriptor), descriptor, written


def check():
    assert build(256, sample)[2]["leaf"] == 1
    assert build(257, sample)[2]["branch"] == 1
    # 256 items with 41-byte ASCII names weigh exactly 30,720 bytes.
    exact = [(f"{i:041d}", sample(i)[1]) for i in range(256)]
    assert build(len(exact), exact.__getitem__)[2]["leaf"] == 1
    exact[-1] = (exact[-1][0] + "x", exact[-1][1])
    assert build(len(exact), exact.__getitem__)[2]["branch"] == 1
    pairs = [("a", sample(0)[1])]
    pairs.extend(("a" + "中丰"[i % 2] + str(i) + "x" * 160, sample(i)[1])
                 for i in range(140))
    pairs.sort(key=lambda row: row[0].encode())
    path = build(len(pairs), pairs.__getitem__, 1)[3]
    root = json.loads(path[0][1])
    assert root["p"] == "61" and root["kids"][0][0] == -1
    # The second branch's byte prefix ends inside a UTF-8 character.
    assert json.loads(path[1][1])["p"] == "61e4b8"
    assert lookup(path, pairs[1][0]) == pairs[1][1]
    assert int(root["w"]) == sum(len(jcs(row)) + 1 for row in pairs)

    # The three-leaf directory from section 2.3.
    pages = {}
    keys = ["img"] + [f"img{sep}{i:03d}" for sep in "-." for i in range(150)]
    pairs = [(key, sample(i)[1]) for i, key in enumerate(keys)]
    _, descriptor, _, _ = build(len(pairs), pairs.__getitem__, emit=pages.__setitem__)
    tree = json.loads(descriptor)["tree"]
    rows, cursor = scan(pages, tree, 3, after="img-148")
    assert [k for k, _ in rows] == ["img-149", "img.000", "img.001"]
    assert cursor == "img.001"
    assert scan(pages, tree, 150, lo=b"img-", hi=b"img.") == (pairs[1:151], None)
    for limit in (1, 3, 50, 150, 301):
        result, cursor = [], None
        while True:
            rows, cursor = scan(pages, tree, limit, after=cursor)
            result.extend(rows)
            if cursor is None:
                break
        assert result == pairs
    # Losing the middle leaf must not make the next leaf appear adjacent.
    missing = json.loads(pages[tree])["kids"][1][1]
    del pages[missing]
    assert scan(pages, tree, 150, after="img-149", lo=b"img.") == (pairs[151:], None)
    try:
        scan(pages, tree, 3, after="img")
    except KeyError as exc:
        assert exc.args == (missing,)
    else:
        raise AssertionError("scan skipped a missing leaf")

    # Hash-cut pages. A set that fits one leaf is the very page the prefix tree writes.
    for size in (0, 1, 256):
        assert prolly_build(size, sample)[:2] == build(size, sample)[:2]
    assert prolly_build(257, sample)[2]["index"] == 1
    assert shorten("ab", "abc") == "abc" and shorten("ab1", "ac") == "ac"
    assert shorten("a中", "a丰x") == "a丰"
    # A larger set keeps every pair in order under descriptors that match, every key is found
    # from the root, and rewriting one path gives the root a full rebuild gives.
    new = "cyfile:" + "f" * 64
    for options in ({}, dict(even=4), dict(short=True), dict(even=4, short=True)):
        pairs = [(f"{i * 7:x}", sample(i)[1]) for i in range(5000)]
        pairs.sort(key=lambda row: row[0].encode())
        pages = {}
        _, descriptor, totals, path = prolly_build(len(pairs), pairs.__getitem__, 4321,
                                                   pages.__setitem__, 16, **options)
        tree = json.loads(descriptor)["tree"]
        assert totals["index"] > 1 and totals["deep"] == len(path) > 2
        assert list(prolly_items(pages, tree)) == pairs
        assert all(find(pages, tree, key) == value for key, value in pairs[::9])
        key, old = pairs[4321]
        assert lookup(path, key) == old
        patched = replace_value(path, key, old, new)[0]
        pairs[4321] = (key, new)
        assert patched == prolly_build(len(pairs), pairs.__getitem__, fanout=16, **options)[0]


def shape(totals):
    return {kind: totals[kind] for kind in ("leaf", "bytes", "branch")}


def compare(fanouts, samples):
    """Print the prefix tree beside hash-cut trees built from the same keys.

    samples: (label, count, item_at, step between the keys of a 10,000-key subset,
    totals of the prefix tree if already built).
    """
    layouts = [("prefix tree", build)]
    for fanout in fanouts:
        for even, short, note in ((0, False, ""), (4, False, " even"), (0, True, " short"),
                                  (4, True, " even short")):
            layouts.append((f"hash cut 1/{fanout}{note}",
                            partial(prolly_build, fanout=fanout, even=even, short=short)))
    stair = [("a" * size, sample(size)[1]) for size in range(1, 1025)]
    sys.setrecursionlimit(10_000)  # the prefix tree of the stair is about 1,000 pages deep
    print()
    print(f"{'keys':24}{'layout':26}{'leaf':>8}{'index':>7}{'page bytes':>13}"
          f"{'pages/lookup':>14}{'deepest':>9}{'bytes/lookup':>14}")
    rows = samples + [("stair, 1 to 1024 bytes", len(stair), stair.__getitem__, 1, None)]
    for label, count, item_at, _, known in rows:
        for name, builder in layouts:
            totals = known if known and builder is build else builder(count, item_at)[2]
            print(f"{label:24}{name:26}{totals['leaf']:>8}{totals['branch'] + totals['index']:>7}"
                  f"{totals['bytes']:>13}{totals['hops'] / count:>14.2f}{totals['deep']:>9}"
                  f"{totals['read'] / count:>14.0f}", flush=True)

    # What one change must write is the set of pages a rebuilt tree has and the old one lacks.
    print()
    print("one change in 10,000 keys, 30 positions: pages written (mean, max), bytes written (mean)")
    places = Random(1).sample(range(9_999), 30)
    for label, _, item_at, step, _ in samples:
        pairs = [item_at(i * step) for i in range(10_000)]
        for name, builder in layouts:
            def pages_of(rows):
                found = {}
                builder(len(rows), rows.__getitem__, emit=found.__setitem__)
                return found

            base = pages_of(pairs)
            line = f"{label:24}{name:26}"
            for change in ("insert", "delete"):
                written = []
                for i in places:
                    rows = list(pairs)
                    if change == "insert":
                        rows.insert(i + 1, (pairs[i][0] + "0", pairs[i][1]))
                    else:
                        del rows[i]
                    new = pages_of(rows)
                    written.append([len(body) for page, body in new.items() if page not in base])
                line += (f"  {change} {sum(map(len, written)) / len(written):.1f}"
                         f" {max(map(len, written))}"
                         f" {sum(map(sum, written)) / len(written):>6.0f}")
            print(line, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--random-keys", action="store_true",
                        help="also compare a second key distribution (sorts keys in memory)")
    parser.add_argument("--prolly", nargs="*", type=int, metavar="FANOUT",
                        help="also compare pages cut by a hash of the key, four variants per "
                             "expected page size (default: 32 128)")
    args = parser.parse_args()
    check()
    vectors = [
        ([], "cypage:1b7ca64bfcdc9b0d0cc569a201d37cc58d911286ad2007f11e4dc91bcceaac47",
         "cymap2:1886e609cbca669d388b7f9c7c774954eaf5a03c4314365bdd5a508cc301cc01"),
        ([("a", sample(0)[1])],
         "cypage:7df49fda0eea48186eaf0b56023c4f86b103ae9ee63632d3454e6960a1a5355e",
         "cymap2:784abbe248db6514ed7b3eab46b5c6677841b6e9856bb076710c4c4fbf2c3939"),
    ]
    for pairs, expected_page, expected_map in vectors:
        name, descriptor, _, path = build(len(pairs), pairs.__getitem__)
        assert path[0][0] == expected_page and name == expected_map
        print(path[0][0], path[0][1].decode())
        print(name, descriptor.decode())

    target = 500_000
    key, old = sample(target)
    name, descriptor, totals, path = build(1_000_000, sample, target)
    assert lookup(path, key) == old
    print(name, descriptor.decode())
    print("pages", totals["branch"] + totals["leaf"], shape(totals))
    print("lookup", key)
    for page_id, body in path:
        node = json.loads(body)
        print(node["kind"], node["n"], node["w"], len(body), page_id)
    new = "cyfile:" + "f" * 64
    new_name, new_descriptor, written = replace_value(path, key, old, new)
    assert new_name != name and len(descriptor) == len(new_descriptor)

    def changed(i):
        return (key, new) if i == target else sample(i)

    rebuilt, root, stats, _ = build(1_000_000, changed, target)
    assert (new_name, new_descriptor, totals) == (rebuilt, root, stats)
    print("updated", new_name, new_descriptor.decode())
    print("rewritten pages", len(path), "bytes", written)
    print("descriptor bytes", len(new_descriptor), "total bytes", written + len(new_descriptor))

    if args.random_keys or args.prolly is not None:
        rng = Random(20261228)
        keys = sorted(f"{rng.getrandbits(128):032x}" for _ in range(1_000_000))
        assert all(keys[i - 1] < keys[i] for i in range(1, len(keys)))

        def random_item(i):
            return keys[i], f"cyfile:{i:064x}"

        name, _, random_totals, path = build(len(keys), random_item, target)
        assert lookup(path, keys[target]) == random_item(target)[1]
    if args.random_keys:
        print("random keys", name, shape(random_totals))
        print("lookup pages", len(path), "bytes", sum(len(body) for _, body in path))
    if args.prolly is not None:
        compare(args.prolly or [32, 128],
                [("sequential decimal", 1_000_000, sample, 1, totals),
                 ("random hex", len(keys), random_item, 100, random_totals)])


if __name__ == "__main__":
    main()
