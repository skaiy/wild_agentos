#!/usr/bin/env python3
"""Validate runtime benchmark reports for the CI hang/stall gate."""

from __future__ import annotations

import json
import math
import statistics
import sys
from pathlib import Path

LATENCY_NAMES = ("health", "invocation_create", "invocation_get", "invocation_cancel")


def need(errors: list[str], cond: bool, message: str) -> None:
    if not cond:
        errors.append(message)


def require_number(errors: list[str], container: object, key: str, label: str) -> float | None:
    if not isinstance(container, dict) or key not in container:
        errors.append(f"missing {label}")
        return None
    value = container[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        errors.append(f"{label} is not numeric")
        return None
    number = float(value)
    if not math.isfinite(number):
        errors.append(f"{label} is not finite")
        return None
    return number


def validate_reports(reports: list[dict], reps: int) -> list[str]:
    errors: list[str] = []
    need(errors, len(reports) == reps, f"expected {reps} reports, got {len(reports)}")
    for report in reports:
        need(errors, report.get("benchmark") == "wild-agentos-runtime-perf", "unexpected benchmark id")
        need(errors, report.get("schema_version") == 1, "unexpected schema_version")
        need(errors, report.get("profile") == "ci-micro", "CI must run the ci-micro profile")

    cold_values: list[float] = []
    for index, report in enumerate(reports, start=1):
        cold = require_number(errors, report, "cold_start_ms", f"report {index} cold_start_ms")
        if cold is not None:
            if cold < 0:
                errors.append(f"report {index} cold_start_ms is negative")
            else:
                cold_values.append(cold)
    if len(cold_values) == len(reports) and reports:
        cold = statistics.median(cold_values)
        # Local debug ci-micro on the recording VM, five repetitions:
        #   cold start 117-118 ms
        #   health p95 <= 0.59 ms
        #   create p95 <= 7.6 ms
        #   get p95 <= 60 ms
        #   cancel p95 <= 2.3 ms
        #   concurrent throughput >= 38.7 req/s (and as high as 795 req/s when 8
        #   creates finish in a few milliseconds)
        #   invocations.json 958 bytes/invocation
        # GitHub-hosted runners are slower and noisier than that VM. The bounds
        # below sit far above the local debug maxima so disk or CPU noise does not
        # fail the build, while a hang or multi-second stall still fails. The gate
        # uses the median of three runs so one noisy sample cannot fail CI.
        need(errors, 0 < cold < 30_000, f"median cold_start_ms {cold} outside (0, 30000)")

    for name in LATENCY_NAMES:
        samples: list[int] = []
        p50s: list[float] = []
        p95s: list[float] = []
        p99s: list[float] = []
        complete = True
        for index, report in enumerate(reports, start=1):
            latency = report.get("latency_ms")
            metric = latency.get(name) if isinstance(latency, dict) else None
            sample = require_number(
                errors, metric, "samples", f"report {index} latency_ms.{name}.samples"
            )
            p50 = require_number(errors, metric, "p50", f"report {index} latency_ms.{name}.p50")
            p95 = require_number(errors, metric, "p95", f"report {index} latency_ms.{name}.p95")
            p99 = require_number(errors, metric, "p99", f"report {index} latency_ms.{name}.p99")
            if None in (sample, p50, p95, p99):
                complete = False
                continue
            if sample < 0 or p50 < 0 or p95 < 0 or p99 < 0:
                errors.append(f"report {index} latency_ms.{name} has a negative value")
                complete = False
                continue
            samples.append(int(sample))
            p50s.append(p50)
            p95s.append(p95)
            p99s.append(p99)
        if not complete or len(samples) != len(reports):
            continue
        need(errors, all(sample > 0 for sample in samples), f"{name} has no samples")
        p50 = statistics.median(p50s)
        p95 = statistics.median(p95s)
        p99 = statistics.median(p99s)
        need(
            errors,
            p50 <= p95 <= p99,
            f"{name} median percentiles are not ordered: {p50} {p95} {p99}",
        )
        bound = 250.0 if name == "health" else 2_000.0
        need(errors, p95 < bound, f"{name} median p95 {p95} ms exceeds {bound} ms")

    ok_values: list[int] = []
    rps_values: list[float] = []
    storage_values: list[float] = []
    for index, report in enumerate(reports, start=1):
        concurrent = report.get("concurrent")
        ok = require_number(errors, concurrent, "ok", f"report {index} concurrent.ok")
        rps = require_number(
            errors, concurrent, "throughput_rps", f"report {index} concurrent.throughput_rps"
        )
        storage = report.get("storage")
        per = require_number(
            errors,
            storage,
            "invocations_json_bytes_per_invocation",
            f"report {index} storage.invocations_json_bytes_per_invocation",
        )
        if ok is not None:
            if ok < 0:
                errors.append(f"report {index} concurrent.ok is negative")
            else:
                ok_values.append(int(ok))
        if rps is not None:
            if rps < 0:
                errors.append(f"report {index} concurrent.throughput_rps is negative")
            else:
                rps_values.append(rps)
        if per is not None:
            if per < 0:
                errors.append(
                    f"report {index} storage.invocations_json_bytes_per_invocation is negative"
                )
            else:
                storage_values.append(per)
    if len(ok_values) == len(reports) and reports:
        ok = statistics.median(ok_values)
        need(errors, ok > 0, "concurrent creates all failed")
    if len(rps_values) == len(reports) and reports:
        rps = statistics.median(rps_values)
        need(errors, rps > 0.5, f"median concurrent throughput {rps} below 0.5 req/s")
    if len(storage_values) == len(reports) and reports:
        per = statistics.median(storage_values)
        need(
            errors,
            0 < per < 65_536,
            f"median invocations JSON bytes/invocation {per} outside (0, 65536)",
        )

    if reports:
        tokens = reports[0].get("golden_token_usage")
        if not isinstance(tokens, dict) or "cases" not in tokens:
            errors.append("missing golden_token_usage.cases")
        else:
            cases = tokens.get("cases") or []
            need(errors, len(cases) >= 10, f"expected golden token cases, got {len(cases)}")
        total = require_number(
            errors, tokens, "total_est_tokens", "golden_token_usage.total_est_tokens"
        )
        if total is not None:
            need(errors, total > 0, "golden token estimate is empty")

    return errors


def main() -> int:
    if len(sys.argv) < 3:
        print("usage: check_perf_report.py <reps> <report.json>...", file=sys.stderr)
        return 64
    reps = int(sys.argv[1])
    paths = sys.argv[2:]
    reports = [json.loads(Path(path).read_text()) for path in paths]
    errors = validate_reports(reports, reps)
    if errors:
        print("perf regression check failed:")
        for error in errors:
            print(f"  - {error}")
        return 1
    print(f"perf regression check passed (median of {reps} ci-micro runs)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
