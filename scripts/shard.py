"""Partition a manifest in order, keeping all runs of each item together."""

import argparse
import re


def shard_slice(value: str) -> slice:
    """Parse a one-based I/N argument for round-robin selection."""
    if not re.fullmatch(r"[1-9][0-9]*/[1-9][0-9]*", value):
        raise argparse.ArgumentTypeError("expected I/N with 1 <= I <= N")
    index, count = map(int, value.split("/"))
    if index > count:
        raise argparse.ArgumentTypeError("shard index exceeds shard count")
    return slice(index - 1, None, count)
