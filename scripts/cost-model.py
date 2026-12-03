#!/usr/bin/env python3
"""Fit cost estimates to saved H1 JMH results and forecast H2/H3/H4/H7.

The forecasts are exploratory component-based estimates, not substitutes for
end-to-end measurements. All accepted JMH scores must be AverageTime (avgt)
in ns/op. The transformation forecast deliberately uses the fitted marginal
ns/event/step slope and omits the regression intercept, which can be a
small-sample fitting artefact (and was negative in the supplied report).
"""

from __future__ import annotations

import argparse
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PILOT_RESULTS = ROOT / "results" / "h1-pilot"
COMPONENT_RESULTS = ROOT / "results" / "h1-components"

H3_ZIPF_UNIQUE_FRACTIONS = {
    0.1: 0.051,
    1.0: 0.28,
    10.0: 0.86,
    100.0: 1.0,
}

H3_AGGREGATE_COUNT = 10_000
H7_AGGREGATE_COUNT = 1_000


def latest_results(directory: Path) -> tuple[Path, list[dict[str, Any]]]:
    """Load the lexicographically latest non-empty JMH JSON result file."""
    if not directory.exists():
        raise FileNotFoundError(f"Results directory does not exist: {directory}")

    candidates: list[tuple[Path, list[dict[str, Any]]]] = []
    for path in sorted(directory.glob("*/jmh-results.json")):
        try:
            rows = json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(rows, list) and rows:
            candidates.append((path, rows))

    if not candidates:
        raise FileNotFoundError(
            f"No non-empty JMH result files found under {directory}"
        )
    return candidates[-1]


def validate_jmh_result(result: dict[str, Any], source: Path) -> float:
    """Return a JMH score in ns/op, rejecting incompatible units/modes."""
    benchmark = result.get("benchmark", "<unknown benchmark>")
    mode = result.get("mode")
    metric = result.get("primaryMetric") or {}
    score = metric.get("score")
    score_unit = metric.get("scoreUnit")

    if score is None:
        raise ValueError(f"{source}: {benchmark} has no primaryMetric.score")
    if mode != "avgt":
        raise ValueError(
            f"{source}: {benchmark} uses mode={mode!r}; expected JMH mode 'avgt'."
        )
    if score_unit != "ns/op":
        raise ValueError(
            f"{source}: {benchmark} reports scoreUnit={score_unit!r}; "
            "expected 'ns/op'. Convert the benchmark output explicitly before "
            "using it in this model."
        )

    value = float(score)
    if value < 0:
        raise ValueError(f"{source}: negative JMH score for {benchmark}: {value}")
    return value


def parameter_rows(
    results: list[dict[str, Any]], benchmark_suffix: str, source: Path
) -> list[tuple[dict[str, str], float]]:
    """Select one benchmark family and validate every selected JMH result."""
    rows: list[tuple[dict[str, str], float]] = []
    for result in results:
        if not result.get("benchmark", "").endswith(benchmark_suffix):
            continue
        score = validate_jmh_result(result, source)
        params = result.get("params") or {}
        rows.append((params, score))

    if not rows:
        raise ValueError(
            f"No benchmark results ending in {benchmark_suffix!r} in {source}"
        )
    return rows


def require_parameter(
    params: dict[str, str], name: str, benchmark_suffix: str
) -> int:
    try:
        return int(params[name])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(
            f"Benchmark {benchmark_suffix!r} is missing a valid integer "
            f"parameter {name!r}: {params}"
        ) from exc


def fit_line(points: list[tuple[float, float]]) -> tuple[float, float, float]:
    """Return intercept, slope and R-squared for y = intercept + slope*x."""
    if len(points) < 2:
        raise ValueError("At least two points are required for a linear fit")

    mean_x = sum(x for x, _ in points) / len(points)
    mean_y = sum(y for _, y in points) / len(points)
    variance_x = sum((x - mean_x) ** 2 for x, _ in points)
    if variance_x == 0:
        raise ValueError("Cannot fit a line when all input values are equal")

    slope = sum(
        (x - mean_x) * (y - mean_y) for x, y in points
    ) / variance_x
    intercept = mean_y - slope * mean_x
    residual_sum = sum(
        (y - (intercept + slope * x)) ** 2 for x, y in points
    )
    total_sum = sum((y - mean_y) ** 2 for _, y in points)
    r_squared = 1.0 if total_sum == 0 else 1 - residual_sum / total_sum
    return intercept, slope, r_squared


def fit_event_step_rate(
    rows: list[tuple[dict[str, str], float]],
    depth_parameter: str,
    benchmark_suffix: str,
) -> tuple[float, float]:
    points = []
    for params, score in rows:
        depth = require_parameter(params, depth_parameter, benchmark_suffix)
        events = require_parameter(params, "eventsPerStream", benchmark_suffix)
        if depth > 0:
            points.append((events * depth, score))
    intercept, slope, _ = fit_line(points)
    return intercept, slope


def get_linear_model(
    rows: list[tuple[dict[str, str], float]],
    event_parameter: str = "eventsPerStream",
    benchmark_suffix: str = "<selected benchmark>",
) -> tuple[float, float, float]:
    return fit_line(
        [
            (
                float(require_parameter(params, event_parameter, benchmark_suffix)),
                score,
            )
            for params, score in rows
        ]
    )


def by_events(
    rows: list[tuple[dict[str, str], float]],
    events: int,
    benchmark_suffix: str,
) -> float:
    for params, score in rows:
        if require_parameter(params, "eventsPerStream", benchmark_suffix) == events:
            return score
    raise KeyError(
        f"No {benchmark_suffix!r} measurement for eventsPerStream={events}"
    )


def seconds(nanoseconds: float) -> str:
    return f"{nanoseconds / 1e9:,.3f}"


def generate_report() -> None:
    pilot_path, pilot = latest_results(PILOT_RESULTS)
    component_path, components = latest_results(COMPONENT_RESULTS)

    reconstruct_rows = parameter_rows(pilot, "reconstructSample", pilot_path)
    upcast_rows = parameter_rows(pilot, "upcastEvents", pilot_path)
    db_read_rows = parameter_rows(
        components, "readStreamFromPostgres", component_path
    )
    db_replay_rows = parameter_rows(
        components, "readAndReplayFromPostgres", component_path
    )
    batch_rows = parameter_rows(
        components, "appendStreamWithJdbcBatch", component_path
    )
    lazy_first_rows = parameter_rows(
        components, "lazyFirstReadTransformAndPersist", component_path
    )
    lazy_repeat_rows = parameter_rows(
        components, "lazyReadAfterEvidenceHit", component_path
    )

    base_reconstruction = [
        (params, score)
        for params, score in reconstruct_rows
        if require_parameter(params, "chainDepth", "reconstructSample") == 0
    ]
    base_intercept, base_per_event, base_r2 = get_linear_model(
        base_reconstruction, benchmark_suffix="reconstructSample"
    )
    transform_intercept, transform_per_event_step = fit_event_step_rate(
        upcast_rows, "chainDepth", "upcastEvents"
    )
    db_read_fit = get_linear_model(
        db_read_rows, benchmark_suffix="readStreamFromPostgres"
    )
    db_replay_fit = get_linear_model(
        db_replay_rows, benchmark_suffix="readAndReplayFromPostgres"
    )
    batch_fit = get_linear_model(
        batch_rows, benchmark_suffix="appendStreamWithJdbcBatch"
    )
    lazy_first_fit = get_linear_model(
        lazy_first_rows, benchmark_suffix="lazyFirstReadTransformAndPersist"
    )
    lazy_repeat_fit = get_linear_model(
        lazy_repeat_rows, benchmark_suffix="lazyReadAfterEvidenceHit"
    )

    def transform(events: float, depth: int) -> float:
        # Use the marginal rate. The fitted intercept is reported but excluded:
        # it was negative in the supplied pilot and is not a per-event cost.
        return max(0.0, transform_per_event_step * events * depth)

    def expected_snapshot_tail(events: int, interval: int) -> float:
        min_length = (events + 1) // 2
        max_length = (3 * events) // 2
        lengths = range(min_length, max_length + 1)
        return sum(length % interval for length in lengths) / len(lengths)

    def db_read(events: int) -> float:
        return max(0.0, db_read_fit[0] + db_read_fit[1] * events)

    def db_replay(events: int) -> float:
        return max(0.0, db_replay_fit[0] + db_replay_fit[1] * events)

    def batch_write(events: int) -> float:
        return max(0.0, batch_fit[0] + batch_fit[1] * events)

    print("Cost model (nanoseconds unless stated); source JMH runs:")
    print(f"  H1 pilot:    {pilot_path.relative_to(ROOT)}")
    print(f"  Components:  {component_path.relative_to(ROOT)}")
    print("  Accepted JMH mode/unit: avgt / ns/op (validated for every selected result).")
    print("  Fits use ordinary least squares on JMH point estimates; no interval propagation.")
    print("  Abbreviations: JMH=Java Microbenchmark Harness; avgt=average time; ns=nanoseconds; us=microseconds.")
    print("    E=events per aggregate (H4 target mean); S=snapshot interval in events.")
    print("    R=accesses per aggregate (H3); R2=coefficient of determination; F=snapshot overhead-reduction factor.")
    print("    k=full replays per aggregate; k*=break-even replay count; versions=schema versions.")
    print("    P_s=projection-rebuild cost for strategy s (omitted/set to zero in H7 estimates).")
    print("    H7 base=read+replay cost; upcast premium=extra transform cost; copy migration=one-time copy cost.")
    print("    In H3 tables, copy=copy-and-transform and lazy=lazy transformation.")
    print()

    print("Fitted rates:")
    print(
        f"  In-memory base replay: {base_intercept:,.1f} ns/aggregate + "
        f"{base_per_event:,.2f} ns/event (R2={base_r2:.4f})"
    )
    print(
        f"  Synthetic all-event upcast: {transform_per_event_step:,.2f} "
        f"ns/event/step; fitted intercept {transform_intercept:,.1f} ns "
        "(intercept excluded from forecasts)"
    )
    print(
        f"  PostgreSQL read: {db_read_fit[0]:,.0f} ns/stream + "
        f"{db_read_fit[1]:,.2f} ns/event (R2={db_read_fit[2]:.4f})"
    )
    print(
        f"  PostgreSQL read+replay: {db_replay_fit[0]:,.0f} ns/stream + "
        f"{db_replay_fit[1]:,.2f} ns/event (R2={db_replay_fit[2]:.4f})"
    )
    print(
        f"  PostgreSQL batch write: {batch_fit[0]:,.0f} ns/stream + "
        f"{batch_fit[1]:,.2f} ns/event (R2={batch_fit[2]:.4f})"
    )
    print()
    print(
        f"H1 indication: the fitted marginal rate is "
        f"{transform_per_event_step / 1_000:.3f} us/event/step, just below "
        "the proposed 0.1-1 us range; this model does not assess H1's R2 or "
        "end-to-end criteria."
    )
    print()

    print("H2 forecast: migration = PostgreSQL read + synthetic transform + batch write.")
    print("    Break-even k = one-time copy migration / extra upcast cost per later replay.")
    h2_break_even_replays: dict[int, float] = {}
    for depth in (3, 9):
        events = 100
        extra_read_cost = transform(events, depth)
        migration = db_read(events) + extra_read_cost + batch_write(events)
        if extra_read_cost <= 0:
            break_even_text = "undefined (no positive upcast premium)"
        else:
            h2_break_even_replays[depth] = migration / extra_read_cost
            break_even_text = f"{h2_break_even_replays[depth]:,.1f} replays"
        print(
            f"  depth={depth}, events={events}: migration={seconds(migration)} "
            f"s/aggregate, upcast premium={extra_read_cost:,.0f} ns/replay, "
            f"k*={break_even_text}"
        )
    print(
        "  Forecast: the estimated copy/upcast break-even falls from "
        f"{h2_break_even_replays[3]:,.1f} to {h2_break_even_replays[9]:,.1f} "
        "replays as depth rises, consistent with H2's predicted direction; "
        "end-to-end measurements must test the actual break-even."
    )
    print("  Full H2 measurements: NOT AVAILABLE (no H2 end-to-end benchmark/result files).")
    print()

    print(
        f"H3 forecast: {H3_AGGREGATE_COUNT:,} aggregates, 100 events each, "
        "3 upcast steps."
    )
    print("    Uniform unique-access fractions use the occupancy formula.")
    print("    Zipf fractions are fixed inputs from eksperimenti.md, not recalculated here.")
    print("    Copy migration reads, transforms and batch-writes all streams.")
    print("    Lazy costs use first-read and subsequent evidence-hit component benchmarks.")
    h3_accesses = (
        ("uniform", 0.1, 1_000),
        ("uniform", 0.25, 2_500),
        ("uniform", 0.5, 5_000),
        ("uniform", 1.0, 10_000),
        ("uniform", 2.0, 20_000),
        ("uniform", 5.0, 50_000),
        ("uniform", 10.0, 100_000),
        ("zipf", 0.1, 1_000),
        ("zipf", 1.0, 10_000),
        ("zipf", 10.0, 100_000),
        ("zipf", 100.0, 1_000_000),
    )
    events = 100
    upcast_per_read = db_replay(events) + transform(events, 3)
    base_per_read = db_replay(events)
    lazy_first = by_events(
        lazy_first_rows, events, "lazyFirstReadTransformAndPersist"
    )
    lazy_repeat = by_events(
        lazy_repeat_rows, events, "lazyReadAfterEvidenceHit"
    )
    copy_migration_per_aggregate = (
        db_read(events) + transform(events, 3) + batch_write(events)
    )
    copy_migration = H3_AGGREGATE_COUNT * copy_migration_per_aggregate

    print("  distribution R   upcast(s)  copy-and-transform(s)  lazy(s)   predicted winner")
    h3_winners: list[str] = []
    for distribution, ratio, access_count in h3_accesses:
        if distribution == "uniform":
            fraction = 1 - (
                1 - 1 / H3_AGGREGATE_COUNT
            ) ** access_count
        else:
            fraction = H3_ZIPF_UNIQUE_FRACTIONS[ratio]

        unique = min(
            H3_AGGREGATE_COUNT,
            round(H3_AGGREGATE_COUNT * fraction),
        )
        repeat = max(0, access_count - unique)
        upcast_total = access_count * upcast_per_read
        copy_total = copy_migration + access_count * base_per_read
        lazy_total = unique * lazy_first + repeat * lazy_repeat

        totals = {
            "upcasting": upcast_total,
            "copy": copy_total,
            "lazy": lazy_total,
        }
        winner = min(totals, key=totals.get)
        h3_winners.append(winner)
        print(
            f"  {distribution:11s} {ratio:>5g} {seconds(upcast_total):>10s} "
            f"{seconds(copy_total):>21s} {seconds(lazy_total):>8s}   {winner}"
        )
    print(
        f"  Forecast: upcasting wins {h3_winners.count('upcasting')}/{len(h3_winners)} "
        "component-estimated cases, so these estimates do not support H3's "
        "predicted lazy-transformation advantage at low Zipf R."
    )
    print("  Full H3 measurements: NOT AVAILABLE (no access-distribution end-to-end benchmarks).")
    print()

    print("H4 forecast: expected final-state snapshot tail over variable stream lengths.")
    print("    E is the target mean; actual integer lengths are uniform from E/2 to 3E/2.")
    print("    Tail for each stream is its actual length modulo S (or its full length if shorter than S).")
    h4_reduction_factors: list[float] = []
    for events in (100, 1_000, 10_000):
        print(f"  E={events}:")
        no_snapshot_premium = transform(events, 9)
        for interval in (100, 500, 1_000):
            if interval >= events:
                continue
            mean_tail = expected_snapshot_tail(events, interval)
            snapshot_premium = transform(mean_tail, 9)
            factor = (
                no_snapshot_premium / snapshot_premium
                if snapshot_premium
                else float("inf")
            )
            h4_reduction_factors.append(factor)
            print(
                f"    S={interval:>5}: mean final tail={mean_tail:,.2f} events, "
                f"expected post-snapshot upcast overhead={snapshot_premium:,.0f} ns, "
                f"overhead reduction factor={factor:,.2f}"
            )
        print(
            f"    S=    0: expected no-snapshot upcast overhead="
            f"{no_snapshot_premium:,.0f} ns"
        )
    print(
        f"  Forecast: snapshots reduce modeled upcast overhead by "
        f"{min(h4_reduction_factors):.2f}x-{max(h4_reduction_factors):.2f}x "
        "in eligible cases, consistent with H4's direction; its 50% accuracy "
        "criterion requires end-to-end measurements."
    )
    print("  Snapshot creation/rebuild cost is not included in these recurring-read estimates.")
    print("  Full H4 measurements: NOT AVAILABLE (no snapshot benchmark/result files).")
    print()

    print(
        f"H7 forecast: {H7_AGGREGATE_COUNT:,} aggregates; "
        "3/10 versions => 2/9 upcast steps; P_s=0."
    )
    print(
        "    IMPORTANT: weak-schema/versioned-event costs use the baseline as an "
        "optimistic proxy; those strategy-specific costs are not measured."
    )
    print("    Costs below omit projection rebuilds and implementation/space costs.")
    h7_break_even_replays: dict[tuple[int, int], float] = {}
    for events in (500, 5_000):
        base = db_replay(events)
        for versions in (3, 10):
            depth = versions - 1
            transform_cost = transform(events, depth)
            migration = db_read(events) + transform_cost + batch_write(events)
            break_even = (
                migration / transform_cost if transform_cost > 0 else None
            )
            break_even_text = (
                f"{break_even:,.1f}" if break_even is not None else "undefined"
            )
            if break_even is not None:
                h7_break_even_replays[(events, versions)] = break_even
            print(
                f"  E={events}, versions={versions}: base={base:,.0f} ns/aggregate, "
                f"upcast premium={transform_cost:,.0f} ns/replay, "
                f"copy migration={migration:,.0f} ns/aggregate, "
                f"upcast/copy k*={break_even_text}"
            )
            for replays in (1, 10, 100, 1_000):
                weak_or_versioned = H7_AGGREGATE_COUNT * replays * base
                upcasting = H7_AGGREGATE_COUNT * replays * (
                    base + transform_cost
                )
                copy = H7_AGGREGATE_COUNT * (migration + replays * base)
                print(
                    f"    k={replays:>4}: weak/versioned baseline proxy="
                    f"{seconds(weak_or_versioned)} s, "
                    f"upcasting={seconds(upcasting)} s, "
                    f"copy={seconds(copy)} s"
                )
    print(
        "  Forecast: in the early E=500, 3-version case, the weak/versioned "
        "baseline proxy is cheapest at the shown k values, but those costs are "
        "not measured; copy catches up with upcasting only after "
        f"k*={h7_break_even_replays[(500, 3)]:,.1f}. In the late E=5,000, "
        "10-version case, copy catches up with upcasting after "
        f"k*={h7_break_even_replays[(5_000, 10)]:,.1f}, but the baseline proxy "
        "still costs less than copy. Thus the model does not establish H7's full "
        "prediction that copy-and-transform is best overall."
    )
    print("  Full H7 measurements: NOT AVAILABLE (no four-strategy end-to-end benchmarks).")
    print()
    print(
        "Limitations: forecasts combine existing component JMH scores, extrapolate "
        "linear fits beyond some measured sizes, and omit variance propagation. "
        "The H3 Zipf fractions are fixed inputs. H4 expected tails are averaged "
        "over the generated integer length range. H7 weak-schema/versioned-event costs "
        "are baseline proxies, not measured results. These forecasts are estimates, "
        "not experimental validation. Run end-to-end H2/H3/H4/H7 suites before "
        "drawing conclusions."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("results") / "cost-model.txt",
        help="report path (default: results/cost-model.txt)",
    )
    arguments = parser.parse_args()

    report_buffer = io.StringIO()
    with redirect_stdout(report_buffer):
        generate_report()
    report = report_buffer.getvalue()

    output_path = arguments.output
    if not output_path.is_absolute():
        output_path = ROOT / output_path
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(report, encoding="utf-8")

    print(report, end="")
    print(f"\nSaved forecast to {output_path}")


if __name__ == "__main__":
    main()
