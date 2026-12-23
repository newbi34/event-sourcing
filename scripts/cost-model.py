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

H2_H3_AGGREGATE_COUNT = 10_000
H7_AGGREGATE_COUNT = 1_000
H3_LAZY_FIRST = "lazyFirstReadAndReplay"
H3_LAZY_CACHED = "lazyCachedReadAndReplay"
H3_COPIED_READ = "copiedReadAndReplay"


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
    heap_arguments = metadata.get("jmhSettings", {}).get("jvmArgs", [])
    return tuple(metadata[key] for key in ("hostname", "gitCommit", "kernel", "javaVersion")) + tuple(heap_arguments)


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
        if result.get("benchmark", "").rsplit(".", 1)[-1] != benchmark_suffix:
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
    points = {}
    for params, score in rows:
        events = require_parameter(params, event_parameter, benchmark_suffix)
        if events <= 0 or events in points:
            raise ValueError(f"{benchmark_suffix}: invalid or duplicate {event_parameter}={events}")
        points[events] = score
    return fit_line(list(points.items()))


def by_events(
    rows: list[tuple[dict[str, str], float]],
    events: int,
    benchmark_suffix: str,
) -> float:
    scores = [
        score for params, score in rows
        if require_parameter(params, "eventsPerStream", benchmark_suffix) == events
    ]
    if len(scores) == 1:
        return scores[0]
    raise ValueError(
        f"Expected one {benchmark_suffix!r} measurement for eventsPerStream={events}, got {len(scores)}"
    )


def seconds(nanoseconds: float) -> str:
    return f"{nanoseconds / 1e9:,.3f}"


def replay_crossing(migration: float, savings_per_cycle: float) -> str:
    if savings_per_cycle <= 0:
        return "no finite crossing"
    crossing = migration / savings_per_cycle
    return f"{crossing:,.2f} cycles (copy first cheaper at {math.floor(crossing) + 1:,})"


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


def h3_accesses_to_match_upcasting(
    lazy_first: float, lazy_cached: float, upcast_read: float
) -> int | None:
    if lazy_first <= upcast_read:
        return 1
    recurring_savings = upcast_read - lazy_cached
    if recurring_savings <= 0:
        return None
    return math.ceil((lazy_first - lazy_cached) / recurring_savings)


def print_h3_forecast(
    count: int, events: int, upcast_premium: float, upcast_base: float, copy_migration: float,
    copied_repeat: float, lazy_first: float, lazy_repeat: float,
) -> None:
    print(f"H3 forecast: {count:,} aggregates, {events} events each, 3 upcast steps.")
    print(f"    Read+replay: copied {copied_repeat:,.0f} ns, lazy cache hit {lazy_repeat:,.0f} ns, "
          f"lazy first read {lazy_first:,.0f} ns.")
    print("    Access counts use the expected occupancy for uniform and Zipf(s=1) sampling.")
    h3_levels = {
        "uniform": (0.1, 0.25, 0.5, 1, 2, 5, 10),
        "zipf": (0.1, 1, 10, 100),
    }
    upcast_per_read = upcast_base + upcast_premium
    lazy_premium = lazy_first - lazy_repeat
    bulk_per_aggregate = copy_migration / count
    crossing = uniform_h3_crossing(lazy_premium, bulk_per_aggregate)
    crossing_text = f"{crossing:.3f}" if crossing is not None else "no positive finite crossing"
    print(f"    Uniform H3.3: M_L={lazy_premium:,.0f}, M_B={bulk_per_aggregate:,.0f}, "
          f"c={copied_repeat:,.0f} ns, R*={crossing_text}.")
    print("    R* = -ln(1 - M_B/M_L) assumes a common recurring read cost.")
    equal_base_accesses = h3_accesses_to_match_upcasting(lazy_premium, 0, upcast_premium)
    fitted_accesses = h3_accesses_to_match_upcasting(lazy_first, lazy_repeat, upcast_per_read)
    print("    Reads per aggregate for lazy to match or beat upcasting: "
          f"{equal_base_accesses if equal_base_accesses is not None else 'no finite crossing'} "
          "with a common recurring cost, "
          f"{fitted_accesses if fitted_accesses is not None else 'no finite crossing'} "
          "with separate read costs.")
    print("  distribution R   distinct %  upcast(s)  copy-and-transform(s)  lazy(s)   predicted winner")
    uniform_comparisons = []
    for distribution, levels in h3_levels.items():
        for ratio in levels:
            access_count = round(ratio * count)
            unique = expected_distinct(count, access_count, distribution)
            totals = {
                "upcasting": access_count * upcast_per_read,
                "copy": copy_migration + access_count * copied_repeat,
                "lazy": unique * lazy_first + (access_count - unique) * lazy_repeat,
            }
            if distribution == "uniform":
                uniform_comparisons.append((ratio, totals["lazy"] < totals["copy"]))
            print(
                f"  {distribution:11s} {ratio:>5g} {100 * unique / count:>10.2f} "
                f"{seconds(totals['upcasting']):>10s} {seconds(totals['copy']):>21s} "
                f"{seconds(totals['lazy']):>8s}   {min(totals, key=totals.get)}"
            )
    brackets = [
        f"{left:g}–{right:g}"
        for (left, cheaper_left), (right, cheaper_right) in zip(
            uniform_comparisons, uniform_comparisons[1:]
        )
        if cheaper_left and not cheaper_right
    ]
    print("    Uniform lazy-to-copy brackets using the table's separate read costs: "
          + (", ".join(brackets) if brackets else "none across the configured R levels"))


def mixed_history_depth(events: int, versions: int, count: int) -> float:
    """Mean number of migrations applied per event in ExperimentTrial's H7 fixture."""
    whole_groups, extra_streams = divmod(count, versions)
    steps = 0
    for first_version in range(1, versions + 1):
        streams = whole_groups + (first_version <= extra_streams)
        width = versions - first_version + 1
        # A step at this revision applies to each event originally below the next revision.
        steps += streams * sum(
            (boundary * events + width - 1) // width for boundary in range(1, width)
        )
    return steps / (count * events)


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


def quadratic_upcast_fits(rows):
    """Fit the extra time per event as a*d + b*d^2, constrained to zero at depth zero."""
    groups = {}
    for params, score in rows:
        groups.setdefault(int(params["eventsPerStream"]), {})[int(params["chainDepth"])] = score
    fits = {}
    for events, scores in sorted(groups.items()):
        points = [(d, (score - scores[0]) / events) for d, score in sorted(scores.items())]
        s2 = sum(d**2 for d, _ in points)
        s3 = sum(d**3 for d, _ in points)
        s4 = sum(d**4 for d, _ in points)
        sy1 = sum(d * y for d, y in points)
        sy2 = sum(d**2 * y for d, y in points)
        determinant = s2 * s4 - s3**2
        a = (sy1 * s4 - sy2 * s3) / determinant
        b = (s2 * sy2 - s3 * sy1) / determinant
        fits[events] = (a, b)
    return fits


def version_counts(events: int, versions: int, count: int) -> list[int]:
    """Count native event versions in the fixed H7 mixed-history fixture."""
    counts = [0] * versions
    whole_groups, extra_streams = divmod(count, versions)
    for first in range(1, versions + 1):
        streams = whole_groups + (first <= extra_streams)
        width = versions - first + 1
        for offset in range(width):
            start = (offset * events + width - 1) // width
            end = ((offset + 1) * events + width - 1) // width
            counts[first + offset - 1] += streams * (end - start)
    return counts


def print_posthoc_model(upcast_results, upcast_path, components, component_path, projection_path, projections,
                        db_read_fit, batch_fit):
    print("POST-HOC ANALYSIS - original hypothesis decisions use cost-model-v2.txt")
    for label, path in (("Upcasting JMH", upcast_path), ("Component JMH", component_path),
                        ("Projection JMH", projection_path)):
        if path is not None:
            print(f"  {label}: {path.relative_to(ROOT) if path.is_relative_to(ROOT) else path}")
    print("  All fit times are ns; displayed workload totals are seconds.")
    rows = parameter_rows(upcast_results, "upcastEvents", upcast_path)
    fits = quadratic_upcast_fits(rows)
    print("\nH1: quadratic extra time per event a*d + b*d^2 (subtract depth-zero score)")
    for events, (a, b) in fits.items():
        print(f"  E={events:>5}: a={a:.3f}, b={b:.3f} ns")

    def transform(events, depth):
        a, b = fits[events]
        return events * (a * depth + b * depth**2)

    def score(method, events):
        return by_events(parameter_rows(components, method, component_path), events, method)

    def bulk_migration(count, events, premium):
        total = count * events
        return db_read_fit[0] + db_read_fit[1] * total + count * premium + batch_fit[0] + batch_fit[1] * total

    # Compact JSON field lengths (including punctuation and null). Only depth 3
    # has a measured copied read/replay; extrapolation assumes proportional cost.
    attributes = ("sourceSystem", "channel", "correlationId", "causationId", "actorId",
                  "requestId", "tenantId", "traceId", "externalReference")
    field_bytes = [sum(len(name) + 8 for name in attributes[:depth]) for depth in range(10)]

    def read_costs(events):
        original = score("readAndReplayFromPostgres", events)
        copied = score("copiedReadAndReplay", events)
        return original, copied - original

    print("\nH2: M / (transform premium - extra copied read/replay cost)")
    print("  Depth 3 read difference is measured; other depths scale by added JSON bytes.")
    print("  Bulk migration still extrapolates the original read/write fits.")
    original, delta3 = read_costs(100)
    print(f"  Original read/replay={original / 1000:.3f} us; depth-3 copy={(original + delta3) / 1000:.3f} us")
    for depth in (3, 9):
        premium = transform(100, depth)
        read_delta = delta3 * field_bytes[depth] / field_bytes[3]
        migration = bulk_migration(H2_H3_AGGREGATE_COUNT, 100, premium)
        print(f"  depth={depth}: M={seconds(migration)} s, transform={premium / 1000:.3f} us/aggregate,"
              f" extra read={read_delta / 1000:.3f} us/aggregate;"
              f" k*={replay_crossing(migration, H2_H3_AGGREGATE_COUNT * (premium - read_delta))}")

    print("\nH3: separate recurring read/replay measurements for all three strategies")
    premium = transform(100, 3)
    migration = bulk_migration(H2_H3_AGGREGATE_COUNT, 100, premium)
    lazy_first = score(H3_LAZY_FIRST, 100)
    lazy_repeat = score(H3_LAZY_CACHED, 100)
    copied_repeat = original + delta3
    print_h3_forecast(H2_H3_AGGREGATE_COUNT, 100, premium, original, migration,
                      copied_repeat, lazy_first, lazy_repeat)
    # Solve the uniform crossing with separate recurring read costs.
    def uniform_difference(ratio):
        return (ratio * (lazy_repeat - copied_repeat)
                - math.expm1(-ratio) * (lazy_first - lazy_repeat) - migration / H2_H3_AGGREGATE_COUNT)

    if lazy_repeat >= copied_repeat and lazy_first > lazy_repeat:
        low, high = 0.0, 100.0
        if uniform_difference(high) > 0:
            for _ in range(60):
                middle = (low + high) / 2
                if uniform_difference(middle) < 0:
                    low = middle
                else:
                    high = middle
            print(f"  Uniform crossing with separate recurring read costs: R*={(low + high) / 2:.4f}")
    print("  Lazy JMH used a short text ID; the original H3 used full case names.")

    print("\nH7: mixed native versions, separate source/copied read costs and projection passes")
    print("  Transform cost for native revision v is p(target-1) - p(v-1).")
    print("  Read penalties scale with the mean number of added JSON bytes.")
    print("  The measured replay-read difference is also a proxy for the projection read penalty.")
    for events in (500, 5_000):
        base, delta3 = read_costs(events)
        projection_read = db_read_fit[0] + db_read_fit[1] * events
        for versions in (3, 10):
            baseline_projection = projections.get((events, 1))
            migrated_projection = projections.get((events, versions))
            if baseline_projection is None or migrated_projection is None:
                print(f"  E={events}, versions={versions}: awaiting projection measurements")
                continue
            counts = version_counts(events, versions, H7_AGGREGATE_COUNT)
            total = events * H7_AGGREGATE_COUNT
            native_bytes = sum(count * field_bytes[v] for v, count in enumerate(counts)) / total
            native_delta = delta3 * native_bytes / field_bytes[3]
            copy_delta = delta3 * field_bytes[versions - 1] / field_bytes[3]
            transform_cost = sum(count * (transform(events, versions - 1) - transform(events, v))
                                 for v, count in enumerate(counts)) / total
            projection_copy = projection_read + copy_delta + migrated_projection
            migration = bulk_migration(H7_AGGREGATE_COUNT, events, transform_cost) / H7_AGGREGATE_COUNT
            migration += projection_copy
            weak_cycle = base + projection_read + 2 * native_delta + baseline_projection
            copy_cycle = base + copy_delta + projection_copy
            upcast_cycle = base + projection_read + 2 * (native_delta + transform_cost) + migrated_projection
            print(f"  E={events}, versions={versions}: transform={transform_cost / 1000:.3f} us/pass,"
                  f" extra copied read={(copy_delta - native_delta) / 1000:.3f} us/pass")
            print(f"    M={seconds(migration * H7_AGGREGATE_COUNT)} s; recurring weak/versioned proxy="
                  f"{seconds(weak_cycle * H7_AGGREGATE_COUNT)} s, upcast={seconds(upcast_cycle * H7_AGGREGATE_COUNT)} s,"
                  f" copy={seconds(copy_cycle * H7_AGGREGATE_COUNT)} s")
            print(f"    upcast/copy k*={replay_crossing(migration, upcast_cycle - copy_cycle)};"
                  f" weak/versioned proxy/copy k*={replay_crossing(migration, weak_cycle - copy_cycle)}")
    print("\nLimitations: copied reads above/below three additions, native mixed history,"
          " projection read penalties and bulk payload-size effects lack direct calibration."
          " These are exploratory extrapolations for sensitivity analysis; original v2 decisions remain fixed.")


def generate_report(
    upcast_source: Path | None, residual_plot: Path | None, projection_source: Path | None = None,
    development: bool = False, posthoc: bool = False,
) -> None:
    if posthoc:
        # Pin the calibration used in the original v3 result review.
        pilot_path = REFERENCE_RESULTS / "pilot/20261219T132643Z/jmh-results.json"
        component_path = REFERENCE_RESULTS / "components/20261219T124659Z/jmh-results.json"
        projection_source = projection_source or REFERENCE_RESULTS / "projections/20261219T152037Z/jmh-results.json"
        pilot = json.loads(pilot_path.read_text(encoding="utf-8-sig"))
        components = json.loads(component_path.read_text(encoding="utf-8-sig"))
    else:
        pilot_directory = PILOT_RESULTS if development else REFERENCE_RESULTS / "pilot"
        component_directory = COMPONENT_RESULTS if development else REFERENCE_RESULTS / "components"
        pilot_path, pilot = latest_results(pilot_directory, require_complete=not development)
        component_path, components = latest_results(component_directory, require_complete=not development)

    deserialize_rows = parameter_rows(pilot, "deserializePayloads", pilot_path)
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
                raise ValueError(f"{path}: reference VM, commit, kernel, Java and heap must match {pilot_path}")
    upcast_fits = fit_upcast_by_length(parameter_rows(upcast_results, "upcastEvents", upcast_path))
    if residual_plot is not None:
        write_residual_plot(residual_plot, upcast_fits)
    db_read_rows = parameter_rows(
        components, "readStreamFromPostgres", component_path
    )
    db_read_and_replay_rows = parameter_rows(
        components, "readAndReplayFromPostgres", component_path
    )
    batch_rows = parameter_rows(
        components, "appendStreamWithJdbcBatch", component_path
    )
    in_memory_reconstruction = [
        (params, score)
        for params, score in reconstruct_rows
        if require_parameter(params, "chainDepth", "reconstructSample") == 0
    ]
    deserialize_fit = get_linear_model(
        deserialize_rows, benchmark_suffix="deserializePayloads"
    )
    in_memory_reconstruction_fit = get_linear_model(
        in_memory_reconstruction, benchmark_suffix="reconstructSample"
    )
    db_read_fit = get_linear_model(
        db_read_rows, benchmark_suffix="readStreamFromPostgres"
    )
    db_read_and_replay_fit = get_linear_model(
        db_read_and_replay_rows, benchmark_suffix="readAndReplayFromPostgres"
    )
    batch_fit = get_linear_model(
        batch_rows, benchmark_suffix="appendStreamWithJdbcBatch"
    )
    if posthoc:
        print_posthoc_model(upcast_results, upcast_path, components, component_path, projection_path,
                            projections, db_read_fit, batch_fit)
        return
    lengths = list(upcast_fits)

    def rate(length: int) -> float:
        return upcast_fits[length].slope / length

    def transform(events: int, depth: float) -> float:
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

    def db_read(events: int) -> float:
        # Includes parsing the JSON payload and constructing StoredEvent objects.
        return max(0.0, db_read_fit[0] + db_read_fit[1] * events)

    def db_read_and_replay(events: int) -> float:
        # Use the jointly measured operation so the parsing cost is counted once.
        return max(0.0, db_read_and_replay_fit[0] + db_read_and_replay_fit[1] * events)

    def batch_write(events: int) -> float:
        return max(0.0, batch_fit[0] + batch_fit[1] * events)

    def bulk_migration(count: int, events: int, transform_per_stream: float) -> float:
        total_events = count * events
        return db_read(total_events) + count * transform_per_stream + batch_write(total_events)

    print("Cost model using saved JMH runs (nanoseconds unless stated):")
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
    print("    PostgreSQL read includes JSON deserialization and StoredEvent construction.")
    print("    In-memory reconstruction includes JSON deserialization, synthetic event IDs, event construction and replay.")
    print("    The in-memory reconstruction and payload-only deserialization fits are diagnostic.")
    print("    Aggregate reads use the measured PostgreSQL read+replay fit directly; "
          "upcasting adds the fitted transformation premium.")
    max_calibrated_read = max(int(params["eventsPerStream"]) for params, _ in db_read_rows)
    max_calibrated_write = max(int(params["eventsPerStream"]) for params, _ in batch_rows)
    print("    Copy migration prices one whole-table scan and one bulk write using stream-level fits.")
    print(f"    These fits were measured through {max_calibrated_read:,} read and "
          f"{max_calibrated_write:,} written events per operation.")
    print("    For larger tables, the migration estimate extrapolates those fits.")
    print("    In H3 tables, copy=copy-and-transform and lazy=lazy transformation.")
    print()

    print("Fitted rates:")
    print(
        f"  In-memory JSON payload deserialization: {deserialize_fit[0]:,.1f} ns/stream + "
        f"{deserialize_fit[1]:,.2f} ns/event (R2={deserialize_fit[2]:.4f})"
    )
    print(
        f"  In-memory reconstruction (depth 0): {in_memory_reconstruction_fit[0]:,.1f} ns/aggregate + "
        f"{in_memory_reconstruction_fit[1]:,.2f} ns/event (R2={in_memory_reconstruction_fit[2]:.4f})"
    )
    print_upcast_fits(upcast_fits)
    print(
        f"  PostgreSQL read (includes JSON deserialization): {db_read_fit[0]:,.0f} ns/stream + "
        f"{db_read_fit[1]:,.2f} ns/event (R2={db_read_fit[2]:.4f})"
    )
    print(
        f"  PostgreSQL read+replay (measured together): {db_read_and_replay_fit[0]:,.0f} ns/stream + "
        f"{db_read_and_replay_fit[1]:,.2f} ns/event (R2={db_read_and_replay_fit[2]:.4f})"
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

    print(f"H2 forecast: one bulk migration of {H2_H3_AGGREGATE_COUNT:,} streams.")
    print("    Break-even k = total copy migration / extra upcast cost per full replay cycle.")
    for depth in (3, 9):
        events = 100
        extra_read_cost = transform(events, depth)
        migration = bulk_migration(H2_H3_AGGREGATE_COUNT, events, extra_read_cost)
        break_even_text = replay_crossing(migration, H2_H3_AGGREGATE_COUNT * extra_read_cost)
        print(
            f"  depth={depth}, events={events}: migration={seconds(migration)} "
            f"s total, upcast premium={extra_read_cost:,.0f} ns/aggregate/replay, "
            f"k*={break_even_text}"
        )
    print()

    component_methods = {row.get("benchmark", "").rsplit(".", 1)[-1] for row in components}
    if not {H3_COPIED_READ, H3_LAZY_FIRST, H3_LAZY_CACHED}.issubset(component_methods):
        print("H3 forecast pending until the updated component suite measures copied reads, lazy first reads, "
              "and one-statement cache hits.")
    else:
        events = 100
        upcast_premium = transform(events, 3)
        copied_repeat = by_events(parameter_rows(components, H3_COPIED_READ, component_path), events, H3_COPIED_READ)
        lazy_first = by_events(parameter_rows(components, H3_LAZY_FIRST, component_path), events, H3_LAZY_FIRST)
        lazy_repeat = by_events(parameter_rows(components, H3_LAZY_CACHED, component_path), events, H3_LAZY_CACHED)
        print_h3_forecast(
            H2_H3_AGGREGATE_COUNT, events, upcast_premium, db_read_and_replay(events),
            bulk_migration(H2_H3_AGGREGATE_COUNT, events, upcast_premium), copied_repeat, lazy_first, lazy_repeat,
        )
    print()

    print("H4 forecast: expected final-state snapshot tail over variable stream lengths.")
    print("    E is the target mean; actual integer lengths are uniform from E/2 to 3E/2.")
    print("    Tail for each stream is its actual length modulo S (or its full length if shorter than S).")
    for events in (100, 1_000, 10_000):
        count = min(1_000, 20_000_000 // (3 * events))
        stream_lengths = range((events + 1) // 2, 3 * events // 2 + 1)
        no_snapshot_premium = math.fsum(transform(length, 9) for length in stream_lengths) / len(stream_lengths)
        print(f"  E={events:,}, aggregates={count:,}:")
        print(f"    S=    0: mean upcast overhead={no_snapshot_premium:,.0f} ns/aggregate")
        for interval in (100, 500, 1_000):
            if interval >= events:
                continue
            tails = [length % interval for length in stream_lengths]
            mean_tail = sum(tails) / len(tails)
            snapshot_premium = math.fsum(transform(tail, 9) for tail in tails) / len(tails)
            if snapshot_premium > 0:
                factor = f"{no_snapshot_premium / snapshot_premium:,.2f}"
            else:
                factor = "unbounded" if no_snapshot_premium > 0 else "undefined"
            print(
                f"    S={interval:>5}: mean final tail={mean_tail:,.2f} events, "
                f"mean upcast overhead={snapshot_premium:,.0f} ns/aggregate, "
                f"component F={factor}, specification F={2 * events / interval:g}"
            )
    print("    The component factor covers recurring transformation overhead. Snapshot rebuilds are timed separately.")
    print()

    print(
        f"H7 forecast: {H7_AGGREGATE_COUNT:,} aggregates; "
        "3/10 versions with mixed-version histories."
    )
    print(
        "    Prediction to test: weak schema and versioned events follow the baseline "
        "read/replay and projection-rebuild costs."
    )
    if projection_path is None:
        print("    Numeric H7 totals require measured projection rebuild costs.")
    else:
        print(f"    Projection measurements: {projection_path}")
    print("    A separate projection pass reads the history again and rebuilds both projections in memory.")
    print("    Upcasting and copy-and-transform rebuild from the same upgraded payloads. "
          "Upcasting also transforms once per projection pass.")
    print("    Copy-and-transform pays for one migrated projection pass during startup.")
    print("    Mixed-history transform estimates scale by the mean number of applicable steps per event. "
          "The cost of scanning events that skip a step is uncalibrated.")
    print("    Projection writes and whole-sample scaling effects are unmeasured.")
    for events in (500, 5_000):
        base = db_read_and_replay(events)
        projection_read = db_read(events)
        for versions in (3, 10):
            baseline_projection = projections.get((events, 1))
            migrated_projection = projections.get((events, versions))
            if baseline_projection is None or migrated_projection is None:
                print(f"  E={events}, versions={versions}: awaiting projection measurements.")
                continue
            depth = mixed_history_depth(events, versions, H7_AGGREGATE_COUNT)
            transform_cost = transform(events, depth)
            migrated_projection_pass = projection_read + migrated_projection
            migration = bulk_migration(H7_AGGREGATE_COUNT, events, transform_cost) / H7_AGGREGATE_COUNT
            migration += migrated_projection_pass
            baseline_cycle = base + projection_read + baseline_projection
            copy_cycle = base + migrated_projection_pass
            cycle_savings = 2 * transform_cost
            upcast_cycle = copy_cycle + cycle_savings
            print(
                f"  E={events}, versions={versions}: base={base:,.0f} ns/aggregate, "
                f"mean applied depth={depth:.3f}, upcast premium={transform_cost:,.0f} ns/pass, "
                f"P_base={projection_read + baseline_projection:,.0f}, "
                f"P_copy={migrated_projection_pass:,.0f} ns/aggregate, "
                f"copy migration={migration:,.0f} ns/aggregate, "
                f"upcast/copy k*={replay_crossing(migration, cycle_savings)}"
            )
            print(f"    Weak/versioned baseline proxy vs copy k*="
                  f"{replay_crossing(migration, baseline_cycle - copy_cycle)}")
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
    parser.add_argument("--posthoc", action="store_true",
                        help="fit quadratic upcasting and account for different recurring read costs")
    arguments = parser.parse_args()
    if arguments.upcast_only and arguments.upcast_results is None:
        parser.error("--upcast-only requires --upcast-results")
    if arguments.posthoc and (arguments.upcast_only or arguments.development_results):
        parser.error("--posthoc uses the full reference calibration")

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
                                arguments.projection_results, arguments.development_results, arguments.posthoc)
            except (OSError, ValueError) as error:
                parser.exit(1, f"{error}\n")
            output_path = output_path or (
                ROOT / "results" / "development-cost-model.txt" if arguments.development_results
                else REFERENCE_RESULTS / ("cost-model-posthoc.txt" if arguments.posthoc else "cost-model.txt")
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
