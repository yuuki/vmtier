"""CI must retain every model check, backend and mutant."""

import argparse
import json
from pathlib import Path
import unittest

import mutate
import quint
from shard import shard_slice

SPECS = Path(__file__).resolve().parents[1] / "specs"


class ShardTest(unittest.TestCase):
    def test_shards_are_one_based(self):
        self.assertEqual(list(range(7))[shard_slice("2/3")], [1, 4])
        for value in ("", "1", "0/1", "1/0", "3/2", "-1/2", "2/3/4"):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                shard_slice(value)

    def test_ci_partitions_cover_each_manifest_once(self):
        checks = quint.parse_manifest(json.loads((SPECS / "checks.json").read_text()))
        for spec, count in (("lifecycle.qnt", 4), ("coldread.qnt", 3)):
            selected = [c for c in checks if c.spec == spec]
            runs = []
            for i in range(1, count + 1):
                part = selected[shard_slice(f"{i}/{count}")]
                self.assertTrue(part)
                runs.extend((c, b) for c in part for b in c.backends)
            self.assertCountEqual(runs, [(c, b) for c in selected for b in c.backends])
        mutants = mutate.load(SPECS / "mutants.json")["mutants"]
        self.assertCountEqual(mutants[shard_slice("1/2")] + mutants[shard_slice("2/2")], mutants)
