"""Exploratory probes against builtin semantics (fork only, never sent upstream)."""

import functools
import itertools
import operator

import pytest

from aiostream import stream

VALUES = [None] + list(range(-7, 8))


def expected(items, key):
    try:
        return ("ok", items[key])
    except Exception as error:  # noqa: BLE001
        return ("error", type(error).__name__)


async def actual(items, key):
    try:
        xs = stream.iterate(items)[key]
        if isinstance(key, slice):
            return ("ok", await stream.list(xs))
        return ("ok", await xs)
    except Exception as error:  # noqa: BLE001
        return ("error", type(error).__name__, str(error))


@pytest.mark.asyncio
async def test_probe_slices():
    mismatches = []
    for n in range(0, 6):
        items = list(range(n))
        for start, stop, step in itertools.product(VALUES, VALUES, [None, 1, 2, 3, -1]):
            key = slice(start, stop, step)
            want, got = expected(items, key), await actual(items, key)
            if want != got[:2]:
                mismatches.append((n, (start, stop, step), want, got))
    for row in mismatches:
        print("SLICE", row)
    assert not [m for m in mismatches if m[3][0] == "ok"], "wrong results"


@pytest.mark.asyncio
async def test_probe_items():
    mismatches = []
    for n in range(0, 6):
        items = list(range(n))
        for index in range(-8, 9):
            want, got = expected(items, index), await actual(items, index)
            if want != got[:2]:
                mismatches.append((n, index, want, got))
    for row in mismatches:
        print("ITEM", row)
    assert not mismatches


@pytest.mark.asyncio
async def test_probe_accumulate_reduce():
    rows = []
    for items in ([], [1], [1, 2, 3]):
        for initial in (None, 0, 10):
            want = list(itertools.accumulate(items, operator.add, initial=initial))
            got = await stream.list(stream.accumulate(stream.iterate(items), operator.add, initial))
            if want != got:
                rows.append(("accumulate", items, initial, want, got))
            try:
                want_r = ("ok", functools.reduce(operator.add, items, *(() if initial is None else (initial,))))
            except Exception as error:  # noqa: BLE001
                want_r = ("error", type(error).__name__)
            try:
                got_r = ("ok", await stream.reduce(stream.iterate(items), operator.add, initial))
            except Exception as error:  # noqa: BLE001
                got_r = ("error", type(error).__name__)
            if want_r != got_r:
                rows.append(("reduce", items, initial, want_r, got_r))
    for row in rows:
        print("ACC", row)
    assert not rows


@pytest.mark.asyncio
async def test_probe_take_skip_enumerate_chunks():
    rows = []
    for n in range(0, 5):
        items = list(range(n))
        for k in range(-2, 6):
            checks = {
                "take": (items[: max(k, 0)], stream.take(stream.iterate(items), k)),
                "takelast": (items[len(items) - k :] if k > 0 else [], stream.takelast(stream.iterate(items), k)),
                "skip": (items[max(k, 0) :], stream.skip(stream.iterate(items), k)),
                "skiplast": (items[: len(items) - k] if k > 0 else items, stream.skiplast(stream.iterate(items), k)),
            }
            for name, (want, xs) in checks.items():
                got = await stream.list(xs)
                if want != got:
                    rows.append((name, n, k, want, got))
    for row in rows:
        print("TS", row)
    assert not rows
