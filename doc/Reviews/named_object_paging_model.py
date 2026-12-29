"""Reproduce the named-object paging examples with Python 3, without dependencies.

Run python3 doc/Reviews/named_object_paging_model.py from cyfs-ndn.
Add --random-keys to measure one million sorted hexadecimal keys as well.
Counts cover serialized page bodies. The map descriptor is measured separately.
"""

import argparse
import hashlib
import json
from collections import Counter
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

    def page(start, stop):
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
                child, weight = page(lo, hi)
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
        if start <= target < stop or n == 0:
            path.append((name, body))
        return name, w

    root, _ = page(0, count)
    descriptor = jcs(dict(v=1, tree=root))
    return obj_id("cymap2", descriptor), descriptor, totals, path[::-1]


def sample(i):
    return f"{i:028d}.bin", f"cyfile:{i:064x}"


def entry(node, key):
    if node["kind"] == "leaf":
        return next(row for row in node["items"] if row[0] == key)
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--random-keys", action="store_true",
                        help="also compare a second key distribution (sorts keys in memory)")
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
    print("pages", totals["branch"] + totals["leaf"], dict(totals))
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

    if args.random_keys:
        rng = Random(20261228)
        keys = sorted(f"{rng.getrandbits(128):032x}" for _ in range(1_000_000))
        assert all(keys[i - 1] < keys[i] for i in range(1, len(keys)))

        def random_item(i):
            return keys[i], f"cyfile:{i:064x}"

        name, _, totals, path = build(len(keys), random_item, target)
        assert lookup(path, keys[target]) == random_item(target)[1]
        print("random keys", name, dict(totals))
        print("lookup pages", len(path), "bytes", sum(len(body) for _, body in path))


if __name__ == "__main__":
    main()
