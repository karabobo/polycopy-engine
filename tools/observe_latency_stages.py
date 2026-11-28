#!/usr/bin/env python3
"""Read-only PERF-07 journal aggregation; exports timing values, never trade identities."""
import argparse
import datetime
import json
import os
import re
import shlex
import subprocess
from pathlib import Path

BASE = re.compile(r"intent (\d+) timing:")
DETAIL = re.compile(r"intent (\d+) (stage_timing|venue_timing):")
PAIR = re.compile(r"(\w+)=([^\s]+)")


def values(message):
    return {k: int(v) if v.isdigit() else v for k, v in PAIR.findall(message)}


def aggregate(records):
    bundles = {}
    active = {}
    for record in records:
        message = record.get("MESSAGE", "")
        if not isinstance(message, str):
            continue
        invocation = record.get("_SYSTEMD_INVOCATION_ID", "unknown")
        match = BASE.search(message)
        if match:
            key = (invocation, match[1])
            base = values(message)
            active[key] = key not in bundles or (
                bundles[key]["base"].get("submit_attempts", 0) == 0 and base.get("submit_attempts", 0) > 0
            )
            if active[key]:
                bundles[key] = {"base": base, "stages": {}, "venue": []}
            continue
        match = DETAIL.search(message)
        if not match:
            continue
        key = (invocation, match[1])
        if not active.get(key):
            continue
        data = values(message)
        if match[2] == "stage_timing":
            bundles[key]["stages"][data["stage"]] = data
        else:
            bundles[key]["venue"].append(data)

    submitted = [b for b in bundles.values() if b["base"].get("submit_attempts", 0) > 0]
    observed = [b for b in submitted if any(v.get("operation") == "sdk_submit" for v in b["venue"])]

    def sdk_summary(v):
        allowed = ["elapsed_us", "build_auth_us", "http_headers_us", "http_body_us", "typed_decode_us",
                   "resolve_requested", "resolve_us", "resolve_queries", "resolve_query_us", "resolve_sleep_us", "http_status"]
        return {k: v[k] for k in allowed if k in v}

    def case(b):
        return {
            "side": b["base"].get("side"),
            "submit_calls": b["base"]["submit_attempts"],
            "first_call_ms": b["base"].get("submit_rtt_first"),
            "total_ms": b["base"].get("total"),
            "stages_us": {k: v["elapsed_us"] for k, v in b["stages"].items()},
            "sdk_calls": [sdk_summary(v) for v in b["venue"] if v.get("operation") == "sdk_submit"],
            "metadata_us": [{"operation": v["operation"], "elapsed_us": v["elapsed_us"],
                             **({"completed": v["completed"]} if "completed" in v else {})}
                            for v in b["venue"] if v.get("operation", "").startswith(("metadata_", "gtd_market_"))],
        }

    tails = [case(b) for b in observed if b["base"].get("submit_rtt_first", 0) > 800]
    multiple = [case(b) for b in observed if b["base"]["submit_attempts"] > 1]
    return {
        "first_executions": len(bundles),
        "submitted_first_executions": len(submitted),
        "instrumented_first_executions": len(observed),
        "tail_threshold_ms": 800,
        "tail_cases": sorted(tails, key=lambda c: c["first_call_ms"]),
        "multiple_submit_cases": sorted(multiple, key=lambda c: c["total_ms"]),
        "latest_instrumented_case": case(observed[-1]) if observed else None,
    }


def journal_records(since):
    process = subprocess.Popen(
        ["journalctl", "-u", "polycopy-engine-persistent", "--since", since, "--no-pager", "-o", "json"],
        stdout=subprocess.PIPE, text=True,
    )
    try:
        for line in process.stdout:
            yield json.loads(line)
    finally:
        process.stdout.close()
        code = process.wait()
        if code:
            raise RuntimeError("journalctl exited with status " + str(code))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", help="Explicit SSH alias or address; required outside the server")
    parser.add_argument("--since", required=True, help="journalctl start time, including timezone")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--remote", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.remote:
        result = aggregate(journal_records(args.since))
        result["collected_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    else:
        if not args.host or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", args.host):
            parser.error("--host must explicitly select an SSH alias or address")
        command = "python3 - --remote --since " + shlex.quote(args.since)
        try:
            process = subprocess.run(
                ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", args.host, command],
                input=Path(__file__).read_text(), text=True, capture_output=True, check=True,
            )
        except subprocess.CalledProcessError as error:
            raise SystemExit(error.stderr.strip() or "SSH observation failed") from error
        result = json.loads(process.stdout)
    rendered = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with open(args.output, "w", opener=lambda path, flags: os.open(path, flags, 0o600)) as handle:
            handle.write(rendered)
    print(rendered, end="")


if __name__ == "__main__":
    main()
