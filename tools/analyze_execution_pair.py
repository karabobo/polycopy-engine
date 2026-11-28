#!/usr/bin/env python3
"""Summarize an explicitly selected pair of execution scopes, without identities.
Input: execution_boundary log lines only. No network access or automatic pairing.
"""
import argparse
import json
import re

PAIR = re.compile(r"(\w+)=([^\s]+)")


def analyze(lines, first, second, first_submit=1, second_submit=1):
    scopes = {str(first): [], str(second): []}
    for line in lines:
        if "execution_boundary:" not in line:
            continue
        fields = dict(PAIR.findall(line))
        if fields.get("scope") in scopes:
            scopes[fields["scope"]].append(fields)
    a, b = scopes[str(first)], scopes[str(second)]
    return analyze_scopes(a, b, first_submit, second_submit)


def analyze_scopes(a, b, first_submit=1, second_submit=1):
    """Measure the selected submissions from two ordered lists of boundary records."""
    if first_submit < 1 or second_submit < 1:
        raise ValueError("submit indices are one-based")
    epochs = {r.get("process_epoch_ns") for r in a + b}
    if not a or not b or len(epochs) != 1 or None in epochs:
        return {"status": "unavailable", "reason": "missing scopes or mixed processes"}

    def timestamp(record):
        value = record.get("monotonic_ns", "")
        return int(value) if value.isdigit() else None

    def event(records, name, index=1):
        found = [r for r in records if r.get("stage") == name]
        return timestamp(found[index - 1]) if len(found) >= index else None

    start = event(a, "execution_start")
    first_send = event(a, "http_transport_start", first_submit)
    reply = event(a, "submit_return", first_submit)
    second_send = event(b, "http_transport_start", second_submit)
    # Select the first durable execution/settlement result after the selected
    # submission. A finalization from another poll scope is never guessed here.
    commits = [(timestamp(r), r["stage"]) for r in a if r.get("stage") in ("execution_commit", "settlement_commit", "rejection_commit", "uncertain_commit")]
    commits = [(t, stage) for t, stage in commits if t is not None and reply is not None and t >= reply]
    commit, result_kind = min(commits) if commits else (None, None)

    def ms(end, begin):
        return (end - begin) / 1_000_000 if end is not None and begin is not None and end >= begin else None

    elapsed = ms(second_send, start)
    serial = all(t is not None for t in (start, first_send, reply, commit, second_send)) and start <= first_send <= reply <= commit <= second_send
    return {
        "status": "measured" if elapsed is not None else "unavailable",
        "path": "serial" if serial else "overlap_or_incomplete",
        "first_start_to_second_transport_ms": elapsed,
        "first_start_to_transport_ms": ms(first_send, start),
        "reply_to_commit_ms": ms(commit, reply),
        "commit_to_second_transport_ms": ms(second_send, commit),
        "result_kind": result_kind,
        "serial_under_300ms": elapsed < 300 if serial and result_kind != "uncertain_commit" else None,
        "boundary": "HTTP client execute invocation, not socket write",
        "eligibility": "caller must verify both signals were ready and strategy-eligible",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("--first", required=True)
    parser.add_argument("--second", required=True)
    parser.add_argument("--first-submit", type=int, default=1)
    parser.add_argument("--second-submit", type=int, default=1)
    args = parser.parse_args()
    with open(args.input) as source:
        result = analyze(source, args.first, args.second, args.first_submit, args.second_submit)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
