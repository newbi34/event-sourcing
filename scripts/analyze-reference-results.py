#!/usr/bin/env python3
"""Reproduce the post-hoc diagnostics from the original end-to-end trials."""

import json
import math
import random
import re
from collections import defaultdict
from pathlib import Path
from statistics import linear_regression, median

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "results/reference/experiment"
RUNS = {
    "h2": "20261219T202536Z", "h3": "20261219T234127Z",
    "h4": "20261220T085146Z", "h5": "20261220T150230Z",
    "h6": "20261220T160837Z", "h7": "20261220T194124Z",
}
UPCAST = "upcasting"
COPY = "copy_and_transform"
RECONSTRUCT = "cycle_1_reconstruct_ns"
RNG = random.Random(12345)


def load(suite):
    cases = defaultdict(list)
    with (REFERENCE / RUNS[suite] / "trials.jsonl").open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            if row["valid"] and not row["warmup"]:
                cases[row["case"]].append(row)
    if not cases or any(len(rows) != 10 for rows in cases.values()):
        raise ValueError(f"{suite}: expected ten valid measured repetitions per case")
    return cases


def metrics(cases, suite, strategy, events, versions, change="attributes", snapshot=0, window=0,
            distribution="full", ratio=1.0):
    name = f"{suite}-{strategy}-e{events}-v{versions}-{change}-s{snapshot}-w{window}-{distribution}-r{ratio}"
    return [row["metrics"] for row in cases[name]]


def interval(a, b, statistic):
    """Independent percentile bootstrap: each draw resamples whole trials within each case."""
    draws = sorted(statistic(RNG.choices(a, k=len(a)), RNG.choices(b, k=len(b))) for _ in range(20_000))
    return draws[499], draws[19499]


def difference(a, b):
    return median(a) - median(b)


def gap_report(a, b):
    low, high = interval(a, b, difference)
    return f"{difference(a, b):+.4f} [{low:+.4f}, {high:+.4f}]"


def recurring(metrics, cycles):
    return (metrics[f"cycle_{cycles}_cumulative_ns"] - metrics["startup_ns"]) / cycles / 1e9


def crossing(a, b):
    """Ratio of copy startup to recurring savings, with unbounded crossing if savings <= 0."""
    gap = difference([row[0] for row in a], [row[0] for row in b])
    return median(row[1] for row in b) / gap if gap > 0 else math.inf


def cost_pairs(rows, cycles):
    return [(recurring(row, cycles), row["startup_ns"] / 1e9) for row in rows]


def analyze_costs():
    cases = load("h2")
    print("H2 measured recurring costs, payload-size penalty proxy and break-even")
    for version in (4, 10):
        a = metrics(cases, "h2", UPCAST, 100, version)
        b = metrics(cases, "h2", COPY, 100, version)
        u, c = cost_pairs(a, 50), cost_pairs(b, 50)
        upcast, copy = median(x[0] for x in u), median(x[0] for x in c)
        premium = median(m["transform_ns"] for m in a) / 50 / 1e9
        read_upcast = median((sum(m[f"cycle_{k}_read_including_transform_ns"] for k in range(1, 51))
                              - m["transform_ns"]) / 50 / 1e9 for m in a)
        read_copy = median(sum(m[f"cycle_{k}_read_including_transform_ns"] for k in range(1, 51))
                           / 50 / 1e9 for m in b)
        comparison = [difference([x[f"cycle_{k}_cumulative_ns"] for x in a],
                                 [x[f"cycle_{k}_cumulative_ns"] for x in b]) for k in range(1, 51)]
        observed = next((k for k, gap in enumerate(comparison, 1) if gap > 0), None)
        low, high = interval(u, c, crossing)
        print(f"  depth={version - 1}: upcast={upcast:.4f}s, copy={copy:.4f}s, transform={premium:.4f}s,"
              f" residual={premium - (upcast - copy):.4f}s")
        print(f"    Read excluding transform: source={read_upcast:.4f}s, copy={read_copy:.4f}s,"
              f" extra copied read={read_copy - read_upcast:.4f}s")
        # This component estimate is independent of the total recurring difference
        # calculation, but both use the same end-to-end trials.
        savings = premium - (read_copy - read_upcast)
        empirical_crossing = median(x[1] for x in c) / savings if savings > 0 else math.inf
        print(f"    Measured-component M/(transform - extra read)={empirical_crossing:.2f} cycles")
        print(f"    source={median(m['storage_before_bytes'] for m in a) / 1e6:.2f} MB,"
              f" additional copy={median(m['storage_after_bytes'] - m['storage_before_bytes'] for m in b) / 1e6:.2f} MB")
        print(f"    M/r={crossing(u, c):.2f} [{low:.2f}, {high:.2f}], observed first crossing={observed}")
    print("  Residual includes read/replay, storage and all other timing differences.")

    cases = load("h3")
    print("\nH3 range of case-median repeat-request times (us)")
    for strategy in (UPCAST, COPY, "lazy_transformation"):
        medians = [
            median(row["metrics"]["cycle_1_repeat_requests_ns"] / row["metrics"]["cycle_1_repeat_requests"] / 1000
                   for row in rows)
            for name, rows in cases.items() if name.startswith(f"h3-{strategy}-")
        ]
        all_accessed = metrics(cases, "h3", strategy, 100, 4, distribution="zipf", ratio=100.0)
        additional = median(m["storage_after_bytes"] - m["storage_before_bytes"] for m in all_accessed)
        print(f"  {strategy}: {min(medians):.2f}-{max(medians):.2f} us;"
              f" additional storage at Zipf R=100: {additional / 1e6:.2f} MB")

    cases = load("h7")
    print("\nH7 recurring cost and modelled crossing M/r (10 directly measured cycles)")
    for e, v in ((500, 3), (5000, 10)):
        costs = {
            strategy: cost_pairs(metrics(cases, "h7", strategy, e, v), 10)
            for strategy in ("weak_schema", "versioned_events", UPCAST, COPY)
        }
        c = costs[COPY]
        for strategy in ("weak_schema", "versioned_events", UPCAST):
            pair = costs[strategy]
            low, high = interval(pair, c, crossing)
            print(f"  E={e} v={v} {strategy}/copy k*={crossing(pair, c):.2f} [{low:.2f}, {high:.2f}]")
        for strategy in costs:
            print(f"    {strategy}: median recurring={median(row[0] for row in costs[strategy]):.4f}s,"
                  f" startup={median(row[1] for row in costs[strategy]):.4f}s")
        if e == 500:
            for strategy in ("weak_schema", "versioned_events"):
                print(f"    {strategy}-upcast recurring gap (s): "
                      + gap_report([row[0] for row in costs[strategy]], [row[0] for row in costs[UPCAST]]))


def analyze_snapshots_and_merges():
    cases = load("h4")
    print("\nH4 absolute reconstruction gap per aggregate (ms), bootstrap 95% CI and point F")
    for events, count, snapshots in ((100, 1000, (0,)), (1000, 1000, (0, 100, 500)),
                                     (10000, 666, (0, 100, 500, 1000))):
        base = None
        for snapshot in snapshots:
            a, b = [[m[RECONSTRUCT] / count / 1e6 for m in metrics(cases, "h4", strategy, events, 10, snapshot=snapshot)]
                    for strategy in (UPCAST, COPY)]
            gap = difference(a, b)
            low, high = interval(a, b, difference)
            if snapshot == 0:
                base = gap
                factor = "-"
            else:
                factor = f"{base / gap:.2f}" if gap else "undefined"
                if low <= 0 <= high:
                    factor += " (denominator CI includes zero)"
            print(f"  E={events:5} S={snapshot:4}: {gap:+.4f} [{low:+.4f}, {high:+.4f}], F={factor}")

    cases = load("h5")
    print("\nH5 reconstruction gap (s), bootstrap 95% CI; observed peak buffer counts")
    t3 = None
    for change, window in (("t3", 0), ("t4", 2), ("t4", 4), ("t4", 8), ("t4", 16)):
        a, b = [metrics(cases, "h5", strategy, 100, 2, change, window=window) for strategy in (UPCAST, COPY)]
        u, c = [[m[RECONSTRUCT] / 1e9 for m in group] for group in (a, b)]
        print(f"  {change} W={window:2}: {gap_report(u, c)};"
              f" buffers={sorted({m['merge_buffer_peak_events'] for m in a})}/{sorted({m['merge_buffer_peak_events'] for m in b})}")
        if change == "t3":
            t3 = (u, c)
        else:
            samples = sorted(
                difference(RNG.choices(u, k=len(u)), RNG.choices(c, k=len(c)))
                - difference(RNG.choices(t3[0], k=len(t3[0])), RNG.choices(t3[1], k=len(t3[1])))
                for _ in range(20_000)
            )
            print(f"    T4 gap minus T3 gap: {difference(u, c) - difference(*t3):+.4f}"
                  f" [{samples[499]:+.4f}, {samples[19499]:+.4f}]")


def count_loc():
    """Count active revision-specific declarations, excluding the fixed shared reader/chain code."""
    java = ROOT / "src/main/java/com/eventstore"
    schema = (java / "account/AccountEventSchema.java").read_text(encoding="utf-8")
    upcaster = (java / "upcasting/OptionalAttributeUpcaster.java").read_text(encoding="utf-8")
    registry = (java / "upcasting/OptionalAttributeUpcasting.java").read_text(encoding="utf-8")
    handlers = {}
    for version in (1, 2):
        opening = re.search(rf"^\s*OPENED_V{version}\([^\n]+", schema, re.M)
        contact = re.search(rf"^    private static String contactEmailV{version}\([^\n]+\n.*?^    }}", schema, re.M | re.S)
        if not opening or not contact:
            raise ValueError("Versioned handler declarations have changed")
        handlers[version] = 1 + len(contact.group().splitlines())
    classes = re.findall(r"^    public static final class (\w+) extends OptionalAttributeUpcaster \{\n(.*?)^    }",
                         upcaster, re.M | re.S)
    if len(classes) != 9:
        raise ValueError("Expected nine additive upcaster declarations")
    step_loc = []
    for name, body in classes:
        if f"new OptionalAttributeUpcaster.{name}()" not in registry:
            raise ValueError(f"Missing registry entry: {name}")
        step_loc.append(2 + len(body.splitlines()) + 1)  # class declaration/close, body, registry entry

    print("\nH6.4 active version-specific handlers and declaration LOC")
    print("  Versioned = opening handler constants + contact handlers. Upcast = step classes + registry entries.")
    print("  Fixed shared dispatch, validation, replay and chain code is excluded from both slopes.")
    versioned_loc, upcast_loc = [], []
    for versions in (1, 3, 10):
        active = 1 if versions == 1 else 2
        vloc = sum(handlers[v] for v in range(1, active + 1))
        uloc = sum(step_loc[:versions - 1])
        versioned_loc.append(vloc)
        upcast_loc.append(uloc)
        print(f"  versions={versions:2}: versioned handlers={2 * active}, LOC={vloc};"
              f" upcast steps={versions - 1}, LOC={uloc}")
    print(f"  LOC slopes (per version): versioned={linear_regression([1, 3, 10], versioned_loc).slope:.3f},"
          f" upcast={linear_regression([1, 3, 10], upcast_loc).slope:.3f}")
    print("  All runs execute the same compiled source; these are active declaration counts, not separately built variants.")


def analyze_h6():
    cases = load("h6")
    print("\nH6 additive histories: 10 versus 1 supported versions")
    for strategy in ("weak_schema", "versioned_events"):
        a, b = [metrics(cases, "h6", strategy, 100, version, "t1") for version in (1, 10)]
        for key in ("storage_before_bytes", "cycle_1_read_including_transform_ns", RECONSTRUCT):
            initial = median(m[key] for m in a)
            evolved = median(m[key] for m in b)
            print(f"  {strategy} {key}: {(evolved / initial - 1) * 100:+.2f}%")
    count_loc()


if __name__ == "__main__":
    analyze_costs()
    analyze_snapshots_and_merges()
    analyze_h6()
