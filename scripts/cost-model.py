#!/usr/bin/env python3
"""Fit cost estimates to saved H1 JMH results and forecast H2/H3/H4/H7.

The forecasts are exploratory component-based estimates, not substitutes for
end-to-end measurements. All accepted JMH scores must be AverageTime (avgt)
in ns/op. Upcasting is fitted separately at each measured stream length.
"""

from __future__ import annotations

import argparse
import io
import json
import math
from bisect import bisect_left
from contextlib import redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PILOT_RESULTS = ROOT / "results" / "h1-pilot"
COMPONENT_RESULTS = ROOT / "results" / "h1-components"
PROJECTION_RESULTS = ROOT / "results" / "h7-projections"
REFERENCE_RESULTS = ROOT / "results" / "reference"

H3_AGGREGATE_COUNT = 10_000
H7_AGGREGATE_COUNT = 1_000


def latest_results(
    directory: Path, require_complete: bool = False
) -> tuple[Path, list[dict[str, Any]]]:
    """Load the lexicographically latest non-empty JMH JSON result file."""
    if not directory.exists():
        raise FileNotFoundError(f"Results directory does not exist: {directory}")

    candidates: list[tuple[Path, list[dict[str, Any]]]] = []
    for path in sorted(directory.glob("*/jmh-results.json")):
        if require_complete and not path.with_name("complete").is_file():
            continue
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


def reference_metadata(path: Path) -> tuple[str, ...]:
    environment = path.with_name("environment.json")
    if not environment.is_file() or not path.with_name("complete").is_file():
        raise ValueError(f"{path}: use a completed reference run with environment.json")
    metadata = json.loads(environment.read_text(encoding="utf-8"))
    if metadata.get("environment") != "reference-linux":
        raise ValueError(f"{path}: calibration requires the reference Linux runner")
    return tuple(metadata[key] for key in ("hostname", "gitCommit", "kernel", "javaVersion"))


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
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{source}: invalid JMH score for {benchmark}: {value}")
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


@dataclass(frozen=True)
class UpcastFit:
    intercept: float
    slope: float
    r_squared: float
    residuals: list[tuple[int, float]]


def fit_upcast_by_length(
    rows: list[tuple[dict[str, str], float]],
) -> dict[int, UpcastFit]:
    grouped: dict[int, dict[int, float]] = {}
    for params, score in rows:
        depth = require_parameter(params, "chainDepth", "upcastEvents")
        events = require_parameter(params, "eventsPerStream", "upcastEvents")
        points = grouped.setdefault(events, {})
        if events <= 0 or depth < 0 or depth in points:
            raise ValueError(f"Invalid or duplicate upcast point E={events}, depth={depth}")
        points[depth] = score

    fits = {}
    for events, points in sorted(grouped.items()):
        if 0 not in points or len(points) < 3:
            raise ValueError(f"E={events} requires depth 0 and at least two positive depths")
        ordered = sorted(points.items())
        intercept, slope, r_squared = fit_line(ordered)
        fits[events] = UpcastFit(intercept, slope, r_squared, [
            (depth, score - (intercept + slope * depth)) for depth, score in ordered
        ])
    return fits


def print_upcast_fits(fits: dict[int, UpcastFit]) -> None:
    print("Upcasting by stream length (OLS over chain depth, including depth 0):")
    for events, fit in fits.items():
        print(
            f"  E={events:>5,}: intercept {fit.intercept:>12,.1f} ns/stream, "
            f"{fit.slope:>12,.1f} ns/step, {fit.slope / events:>8,.2f} ns/event/step, "
            f"R2={fit.r_squared:.4f}"
        )


def write_residual_plot(path: Path, fits: dict[int, UpcastFit]) -> None:
    """Write a standalone SVG with one residual scale per stream length."""
    width = 660
    panel_height = 175
    height = 50 + panel_height * len(fits)
    left, right = 95, 630
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img">',
        '<title>H1 upcasting residuals by stream length</title>',
        f'<rect width="{width}" height="{height}" fill="white"/>',
        '<g font-family="sans-serif" font-size="12" fill="#19283c">',
        '<text x="20" y="24" font-size="18">Upcasting residuals by stream length</text>',
        '<text x="20" y="43">Observed − fitted time (µs per stream). Vertical scales vary.</text>',
    ]
    max_depth = max(depth for fit in fits.values() for depth, _ in fit.residuals)
    for index, (events, fit) in enumerate(fits.items()):
        top = 60 + index * panel_height
        zero = top + 64
        limit = max(0.001, max(abs(value) / 1000 for _, value in fit.residuals))
        svg.extend([
            f'<text x="{left}" y="{top + 8}" font-weight="bold">E = {events:,}</text>',
            f'<line x1="{left}" y1="{zero - 45}" x2="{left}" y2="{zero + 45}" stroke="#60738a"/>',
            f'<line x1="{left}" y1="{zero}" x2="{right}" y2="{zero}" stroke="#60738a"/>',
            *(
                f'<text x="{left - 8}" y="{zero - offset + 4}" text-anchor="end">{label}</text>'
                for offset, label in ((45, f"+{limit:.3g}"), (0, "0"), (-45, f"−{limit:.3g}"))
            ),
            f'<text x="{(left + right) / 2}" y="{top + 149}" text-anchor="middle">Chain depth</text>',
        ])
        for depth, value in fit.residuals:
            x = left + (right - left) * depth / max_depth
            y = zero - 45 * value / 1000 / limit
            svg.append(
                f'<circle cx="{x:.2f}" cy="{y:.2f}" r="4" fill="#176da0">'
                f'<title>Depth {depth}: {value / 1000:+.3f} µs</title></circle>'
            )
            svg.append(f'<text x="{x:.2f}" y="{top + 129}" text-anchor="middle">{depth}</text>')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join([*svg, "</g>", "</svg>"]) + "\n", encoding="utf-8")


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


def expected_distinct(aggregate_count: int, access_count: int, distribution: str) -> float:
    if aggregate_count == 1:
        return float(access_count > 0)
    if distribution == "uniform":
        return -aggregate_count * math.expm1(access_count * math.log1p(-1 / aggregate_count))
    harmonic = math.fsum(1 / rank for rank in range(1, aggregate_count + 1))
    return math.fsum(
        -math.expm1(access_count * math.log1p(-1 / (rank * harmonic)))
        for rank in range(1, aggregate_count + 1)
    )


def uniform_h3_crossing(lazy_premium: float, bulk_per_aggregate: float) -> float | None:
    if 0 < bulk_per_aggregate < lazy_premium:
        return -math.log1p(-bulk_per_aggregate / lazy_premium)
    return None


def projection_scores(
    source: Path | None, development: bool
) -> tuple[Path | None, dict[tuple[int, int], float]]:
    if source is None:
        directory = PROJECTION_RESULTS if development else REFERENCE_RESULTS / "projections"
        try:
            source, results = latest_results(directory, require_complete=not development)
        except FileNotFoundError:
            return None, {}
    else:
        results = json.loads(source.read_text(encoding="utf-8-sig"))
    benchmark = "h7RebuildProjections"
    scores = {}
    for params, score in parameter_rows(results, benchmark, source):
        events = require_parameter(params, "eventsPerStream", benchmark)
        versions = require_parameter(params, "versions", benchmark)
        if (events, versions) in scores:
            raise ValueError(f"{source}: duplicate projection result for E={events}, versions={versions}")
        scores[events, versions] = score
    return source, scores


def print_gc_metrics(results: list[dict[str, Any]]) -> None:
    rows = sorted(
        (int(row["params"]["eventsPerStream"]), int(row["params"]["chainDepth"]),
         row["secondaryMetrics"])
        for row in results
        if row.get("benchmark", "").endswith(".upcastEvents")
        and "gc.alloc.rate.norm" in row.get("secondaryMetrics", {})
    )
    if not rows:
        return
    print("JMH GC profiler (GC count/time totals across measurement iterations):")
    print("       E  depth        bytes/stream  collections     GC ms")
    for events, depth, metrics in rows:
        allocated = metrics["gc.alloc.rate.norm"]["score"]
        count = metrics.get("gc.count", {}).get("score", 0)
        time = metrics.get("gc.time", {}).get("score", 0)
        print(f"  {events:>6,}  {depth:>5}  {allocated:>18,.0f}  {count:>11.0f}  {time:>8.0f}")


def generate_report(
    upcast_source: Path | None, residual_plot: Path | None, projection_source: Path | None = None,
    development: bool = False,
) -> None:
    pilot_directory = PILOT_RESULTS if development else REFERENCE_RESULTS / "pilot"
    component_directory = COMPONENT_RESULTS if development else REFERENCE_RESULTS / "components"
    pilot_path, pilot = latest_results(pilot_directory, require_complete=not development)
    component_path, components = latest_results(component_directory, require_complete=not development)

    reconstruct_rows = parameter_rows(pilot, "reconstructSample", pilot_path)
    if upcast_source is None:
        upcast_path, upcast_results = pilot_path, pilot
    else:
        upcast_path = upcast_source
        upcast_results = json.loads(upcast_path.read_text(encoding="utf-8-sig"))
    projection_path, projections = projection_scores(projection_source, development)
    if not development:
        reference = reference_metadata(pilot_path)
        for path in (component_path, upcast_path, projection_path):
            if path is not None and reference_metadata(path) != reference:
                raise ValueError(f"{path}: reference VM, commit, kernel and Java must match {pilot_path}")
    upcast_fits = fit_upcast_by_length(parameter_rows(upcast_results, "upcastEvents", upcast_path))
    if residual_plot is not None:
        write_residual_plot(residual_plot, upcast_fits)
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

    lengths = list(upcast_fits)

    def rate(length: int) -> float:
        return upcast_fits[length].slope / length

    def transform(events: float, depth: int) -> float:
        # Forecast the fitted cost difference from depth zero at the same stream length.
        index = bisect_left(lengths, events)
        if index == 0:
            per_event = rate(lengths[0])
        elif index == len(lengths):
            per_event = rate(lengths[-1])
        else:
            lower, upper = lengths[index - 1:index + 1]
            fraction = (events - lower) / (upper - lower)
            per_event = rate(lower) + fraction * (rate(upper) - rate(lower))
        return max(0.0, per_event * events * depth)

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
    print("  Environment: development (exploratory)" if development else "  Environment: reference Linux")
    print(f"  H1 pilot:    {pilot_path.relative_to(ROOT)}")
    print(f"  Upcasting:  {upcast_path}")
    print(f"  Components:  {component_path.relative_to(ROOT)}")
    print("  Accepted JMH mode/unit: avgt / ns/op (validated for every selected result).")
    print("  Fits use ordinary least squares on JMH point estimates; no interval propagation.")
    print("  Abbreviations: JMH=Java Microbenchmark Harness; avgt=average time; ns=nanoseconds; us=microseconds.")
    print("    E=events per aggregate (H4 target mean); S=snapshot interval in events.")
    print("    R=accesses per aggregate (H3); R2=coefficient of determination; F=snapshot overhead-reduction factor.")
    print("    k=full replays per aggregate; k*=break-even replay count; versions=schema versions.")
    print("    P_s=projection-rebuild cost for strategy s.")
    print("    H7 base=read+replay cost; upcast premium=extra transform cost; copy migration=one-time copy cost.")
    print("    Copy migration assumes one whole-table scan and bulk write, not per-stream transactions.")
    print("    In H3 tables, copy=copy-and-transform and lazy=lazy transformation.")
    print()

    print("Fitted rates:")
    print(
        f"  In-memory base replay: {base_intercept:,.1f} ns/aggregate + "
        f"{base_per_event:,.2f} ns/event (R2={base_r2:.4f})"
    )
    print_upcast_fits(upcast_fits)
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
    print("Upcasting forecasts use fitted differences from depth zero.")
    print("Between measured lengths the per-event slopes are interpolated; outside "
          "the range the closest measured rate is used.")
    print()

    print("H2 forecast: migration = PostgreSQL read + upcast + batch write.")
    print("    Break-even k = one-time copy migration / extra upcast cost per later replay.")
    for depth in (3, 9):
        events = 100
        extra_read_cost = transform(events, depth)
        migration = db_read(events) + extra_read_cost + batch_write(events)
        if extra_read_cost <= 0:
            break_even_text = "undefined (no positive upcast premium)"
        else:
            break_even_text = f"{migration / extra_read_cost:,.1f} replays"
        print(
            f"  depth={depth}, events={events}: migration={seconds(migration)} "
            f"s/aggregate, upcast premium={extra_read_cost:,.0f} ns/replay, "
            f"k*={break_even_text}"
        )
    print("  Full H2 measurements: NOT AVAILABLE (no H2 end-to-end benchmark/result files).")
    print()

    print(
        f"H3 forecast: {H3_AGGREGATE_COUNT:,} aggregates, 100 events each, "
        "3 upcast steps."
    )
    print("    Uniform unique-access fractions use the occupancy formula.")
    print("    Zipf occupancy uses p_rank = 1/(rank * H_N) and sum(1 - (1 - p_rank)^A).")
    print("    Copy migration reads, transforms and batch-writes the full table in one pass.")
    print("    Lazy costs use first-read and subsequent evidence-hit component benchmarks.")
    h3_levels = {
        "uniform": (0.1, 0.25, 0.5, 1, 2, 5, 10),
        "zipf": (0.1, 1, 10, 100),
    }
    events = 100
    upcast_per_read = db_replay(events) + transform(events, 3)
    base_per_read = db_replay(events)
    lazy_first = by_events(
        lazy_first_rows, events, "lazyFirstReadTransformAndPersist"
    )
    lazy_repeat = by_events(
        lazy_repeat_rows, events, "lazyReadAfterEvidenceHit"
    )
    total_events = H3_AGGREGATE_COUNT * events
    copy_migration = (
        db_read(total_events)
        + H3_AGGREGATE_COUNT * transform(events, 3)
        + batch_write(total_events)
    )

    lazy_premium = lazy_first - lazy_repeat
    bulk_per_aggregate = copy_migration / H3_AGGREGATE_COUNT
    crossing = uniform_h3_crossing(lazy_premium, bulk_per_aggregate)
    crossing_text = f"{crossing:.3f}" if crossing is not None else "no positive finite crossing"
    print(f"    Uniform H3.3: M_L={lazy_premium:,.0f}, M_B={bulk_per_aggregate:,.0f}, "
          f"c={base_per_read:,.0f} ns; R*={crossing_text}.")
    print("    R* = -ln(1 - M_B/M_L) assumes a common recurring read cost c that cancels.")
    print(f"    The table uses the measured lazy repeat cost of {lazy_repeat:,.0f} ns "
          "and copy read cost c.")
    print("  distribution R   distinct %  upcast(s)  copy-and-transform(s)  lazy(s)   predicted winner")
    h3_winners: list[str] = []
    for distribution, ratio in (
        (distribution, ratio) for distribution, levels in h3_levels.items() for ratio in levels
    ):
        access_count = round(ratio * H3_AGGREGATE_COUNT)
        unique = expected_distinct(H3_AGGREGATE_COUNT, access_count, distribution)
        repeat = access_count - unique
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
            f"  {distribution:11s} {ratio:>5g} {100 * unique / H3_AGGREGATE_COUNT:>10.2f} "
            f"{seconds(upcast_total):>10s} "
            f"{seconds(copy_total):>21s} {seconds(lazy_total):>8s}   {winner}"
        )
    print(
        f"  Forecast: upcasting wins {h3_winners.count('upcasting')}/{len(h3_winners)} "
        "component-estimated cases. These are forecasts, not evidence for or "
        "against H3's strategy prediction."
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
        "3/10 versions => 2/9 upcast steps."
    )
    print(
        "    Prediction to test: weak schema and versioned events follow the baseline "
        "read/replay and projection-rebuild costs."
    )
    if projection_path is None:
        print("    Numeric H7 totals require measured projection rebuild costs.")
    else:
        print(f"    Projection measurements: {projection_path}")
    print("    P is the measured in-memory rebuild of both projections per aggregate.")
    print("    Copy-and-transform includes one migrated projection rebuild in M and "
          "the migrated rebuild in P for each later cycle.")
    print("    Upcasting models projection rebuilds as a separate read of the history, "
          "with one transform shared by both projections.")
    print("    Projection I/O and whole-sample scaling effects are unmeasured.")
    for events in (500, 5_000):
        base = db_replay(events)
        for versions in (3, 10):
            baseline_projection = projections.get((events, 1))
            migrated_projection = projections.get((events, versions))
            if baseline_projection is None or migrated_projection is None:
                print(f"  E={events}, versions={versions}: awaiting projection measurements.")
                continue
            depth = versions - 1
            transform_cost = transform(events, depth)
            total_events = H7_AGGREGATE_COUNT * events
            migration = (
                db_read(total_events)
                + H7_AGGREGATE_COUNT * transform_cost
                + batch_write(total_events)
            ) / H7_AGGREGATE_COUNT + migrated_projection
            baseline_cycle = base + baseline_projection
            upcast_cycle = baseline_cycle + 2 * transform_cost
            copy_cycle = base + migrated_projection
            cycle_savings = upcast_cycle - copy_cycle
            break_even = (
                migration / cycle_savings if cycle_savings > 0 else None
            )
            break_even_text = (
                f"{break_even:,.1f}" if break_even is not None else "undefined"
            )
            print(
                f"  E={events}, versions={versions}: base={base:,.0f} ns/aggregate, "
                f"upcast premium={transform_cost:,.0f} ns/replay, "
                f"P_base={baseline_projection:,.0f}, P_copy={migrated_projection:,.0f} ns/aggregate, "
                f"copy migration={migration:,.0f} ns/aggregate, "
                f"upcast/copy k*={break_even_text}"
            )
            for replays in (1, 10, 100, 1_000):
                weak_or_versioned = H7_AGGREGATE_COUNT * replays * baseline_cycle
                upcasting = H7_AGGREGATE_COUNT * replays * upcast_cycle
                copy = H7_AGGREGATE_COUNT * (migration + replays * copy_cycle)
                print(
                    f"    k={replays:>4}: weak/versioned baseline proxy="
                    f"{seconds(weak_or_versioned)} s, "
                    f"upcasting={seconds(upcasting)} s, "
                    f"copy={seconds(copy)} s"
                )
    print(
        "  Forecast break-even counts depend on extrapolated bulk-operation "
        "costs and unmeasured baseline proxies."
    )
    print("  Full H7 measurements: NOT AVAILABLE (no four-strategy end-to-end benchmarks).")
    print()
    print(
        "Limitations: forecasts combine existing component JMH scores, extrapolate "
        "linear fits beyond some measured sizes, and omit variance propagation. "
        "The H3 occupancy estimates assume independent accesses. H4 expected tails are averaged "
        "over the generated integer length range. H7 weak-schema/versioned-event costs "
        "are baseline proxies, not measured results. These forecasts are estimates, "
        "not experimental validation."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        help="report path (defaults to a report in the selected results directory)",
    )
    parser.add_argument("--upcast-results", type=Path, help="override upcasting JMH JSON")
    parser.add_argument("--upcast-only", action="store_true", help="analyze upcasting and GC only")
    parser.add_argument("--residual-plot", type=Path, help="write the upcasting residual plot as SVG")
    parser.add_argument("--projection-results", type=Path, help="override H7 projection JMH JSON")
    parser.add_argument("--development-results", action="store_true",
                        help="read historical development result directories for exploratory analysis")
    arguments = parser.parse_args()
    if arguments.upcast_only and arguments.upcast_results is None:
        parser.error("--upcast-only requires --upcast-results")

    output_path = arguments.output
    report_buffer = io.StringIO()
    with redirect_stdout(report_buffer):
        if arguments.upcast_only:
            path = arguments.upcast_results
            results = json.loads(path.read_text(encoding="utf-8-sig"))
            fits = fit_upcast_by_length(parameter_rows(results, "upcastEvents", path))
            print(f"JMH source: {path}")
            print_upcast_fits(fits)
            print_gc_metrics(results)
            write_residual_plot(arguments.residual_plot or path.with_name("residuals.svg"), fits)
            output_path = output_path or path.resolve().with_name("analysis.txt")
        else:
            try:
                generate_report(arguments.upcast_results, arguments.residual_plot,
                                arguments.projection_results, arguments.development_results)
            except (OSError, ValueError) as error:
                parser.exit(1, f"{error}\n")
            output_path = output_path or (
                ROOT / "results" / "development-cost-model.txt" if arguments.development_results
                else REFERENCE_RESULTS / "cost-model.txt"
            )
    report = report_buffer.getvalue()

    if not output_path.is_absolute():
        output_path = ROOT / output_path
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(report, encoding="utf-8")

    print(report, end="")
    print(f"\nSaved report to {output_path}")


if __name__ == "__main__":
    main()
