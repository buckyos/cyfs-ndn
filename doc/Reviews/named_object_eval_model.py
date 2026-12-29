"""Executable examples for NamedObject addressing §3, using the paging model.

Run with python3 -B doc/Reviews/named_object_eval_model.py from cyfs-ndn.
Assumes well-formed v1 trees from build(). Only models typed point lookups,
content IDs and local cache misses, without networking, access control or GC.
"""

import json
import unittest
from typing import NamedTuple

from named_object_paging_model import build, edge, jcs, obj_id


class Ref(NamedTuple):
    root: str
    steps: tuple = ()

    def select(self, operation, key):
        return Ref(self.root, self.steps + ((operation, key),))


class NeedPull(Exception):
    pass


class Missing(Exception):
    pass


class Evaluator:
    def __init__(self, store):
        self.store = store
        self.cache = {}
        self.reads = []

    def load(self, name):
        if name not in self.cache:
            self.reads.append(name)
            if name not in self.store:
                raise NeedPull(name)
            data = self.store[name]
            if obj_id(name.split(":", 1)[0], data) != name:
                raise ValueError("wrong object")
            self.cache[name] = json.loads(data)
        return self.cache[name]

    def member(self, tree, key):
        raw = key.encode("utf-8")
        while True:
            page = self.load(tree)
            if page["kind"] == "leaf":
                for k, target in page["items"]:
                    if k == key:
                        return target
                raise Missing(key)
            prefix = bytes.fromhex(page["p"])
            if not raw.startswith(prefix):
                raise Missing(key)
            by_byte = {row[0]: row[1] for row in page["kids"]}
            tree = by_byte.get(edge(raw, len(prefix)))
            if tree is None:
                raise Missing(key)

    def resolve_id(self, ref):
        current = ref.root
        for op, key in ref.steps:
            kind = current.split(":", 1)[0]
            if (kind, op) in {("cymap2", "Key"), ("cydir2", "Name")}:
                current = self.member(self.load(current)["tree"], key)
            elif (kind, op, key) == ("cyfile", "Field", "content"):
                current = self.load(current)["content"]
            else:
                raise TypeError(kind, op)
        return current

    def get_object(self, ref):
        return self.load(self.resolve_id(ref))


def make_map(store, rows):
    items = sorted(rows.items())
    root, head, _, _ = build(len(items), items.__getitem__, emit=store.__setitem__)
    store[root] = head
    return root


class AddressingTest(unittest.TestCase):
    def setUp(self):
        self.store = {}
        self.ev = Evaluator(self.store)
        self.content = obj_id("sha256", b"pic")
        self.body = jcs(dict(create_time=0, last_update_time=0, size=3,
                             content=self.content))
        self.file = obj_id("cyfile", self.body)

    def test_demand_and_resume(self):
        rows = {"img": self.file}
        rows.update({f"img{sep}{i:03d}": self.file for sep in "-." for i in range(150)})
        other_file = obj_id("cyfile", jcs(dict(json.loads(self.body), name="other")))
        rows["img.002"] = other_file
        root = make_map(self.store, rows)
        tree = json.loads(self.store[root])["tree"]
        left, middle, right = (row[1] for row in json.loads(self.store[tree])["kids"])
        del self.store[left]
        saved = self.store.pop(middle)

        target = Ref(root).select("Key", "img.001")
        content = target.select("Field", "content")
        self.assertEqual(self.ev.resolve_id(Ref(root)), root)
        self.assertEqual(self.ev.reads, [])
        self.assertEqual(self.ev.resolve_id(target), self.file)
        other = Ref(root).select("Key", "img.002")
        self.assertEqual(self.ev.resolve_id(other), other_file)
        self.assertEqual(self.ev.reads, [root, tree, right])

        with self.assertRaises(NeedPull) as err:
            self.ev.get_object(target)
        self.assertEqual(err.exception.args, (self.file,))
        self.store[self.file] = self.body
        self.assertEqual(self.ev.resolve_id(content), self.content)
        self.assertEqual(self.ev.get_object(target), json.loads(self.body))
        self.assertEqual(self.ev.reads, [root, tree, right, self.file, self.file])

        pending = Ref(root).select("Key", "img-001")
        with self.assertRaises(NeedPull) as err:
            self.ev.resolve_id(pending)
        self.assertEqual(err.exception.args, (middle,))
        with self.assertRaises(Missing):
            self.ev.resolve_id(Ref(root).select("Key", "img/001"))
        self.assertEqual(self.ev.reads, [root, tree, right, self.file, self.file, middle])
        self.store[middle] = self.store[right]
        with self.assertRaises(ValueError):
            self.ev.resolve_id(pending)
        self.store[middle] = saved
        self.assertEqual(self.ev.resolve_id(pending), self.file)

    def test_literal_key_and_nested_path(self):
        child = make_map(self.store, {"b": self.file})
        root = make_map(self.store, {"": child, "a": child, "a/b": self.content})
        direct = Ref(root).select("Key", "a/b")
        nested = Ref(root).select("Key", "a").select("Key", "b")
        self.assertEqual(nested, Ref(root, (("Key", "a"), ("Key", "b"))))
        self.assertEqual(self.ev.resolve_id(direct), self.content)
        self.assertEqual(self.ev.resolve_id(nested), self.file)
        self.assertEqual(self.ev.resolve_id(Ref(root).select("Key", "")), child)

    def test_old_reference_after_replacement(self):
        old_root = make_map(self.store, {"photo": self.file})
        old_ref = Ref(old_root).select("Key", "photo")
        new_root = make_map(self.store, {})
        with self.assertRaises(Missing):
            self.ev.resolve_id(Ref(new_root).select("Key", "photo"))
        self.assertEqual(self.ev.resolve_id(old_ref), self.file)

    def test_directory_and_map_share_storage(self):
        names = ("0", "01", "name", "tree", "body")
        root = make_map(self.store, dict.fromkeys(names, self.file))
        head = json.loads(self.store[root])
        head.update(base=dict(name="photos", create_time=0, last_update_time=0),
                    file_count="5", file_size="15", total_size="15")
        descriptor = jcs(head)
        directory = obj_id("cydir2", descriptor)
        self.store[directory] = descriptor
        for name in names:
            item = Ref(directory).select("Name", name)
            self.assertEqual(self.ev.resolve_id(item), self.file)
            self.assertEqual(self.ev.resolve_id(Ref(root).select("Key", name)), self.file)
        with self.assertRaises(TypeError):
            self.ev.resolve_id(Ref(directory).select("Name", "0").select("Name", "content"))
        self.assertEqual(self.ev.reads, [directory, head["tree"], root])


if __name__ == "__main__":
    unittest.main()
