#!/usr/bin/env python3
"""Offline benchmark log analysis. Synthetic transport is NOT production HTTP."""
import argparse
import json
import math
import re
from collections import defaultdict
from analyze_execution_pair import PAIR, analyze


def distribution(values):
    ordered = sorted(v for v in values if v is not None)
    if not ordered:
        return {"n": 0, "p50_ms": None, "p95_ms": None, "max_ms": None}
    return {"n": len(ordered), "p50_ms": ordered[math.ceil(len(ordered)*.5)-1],
            "p95_ms": ordered[math.ceil(len(ordered)*.95)-1], "max_ms": ordered[-1]}


def wait_union_ms(records, start, end):
    """Union clipped wait intervals; overlapping metadata never counts twice."""
    spans=[]
    for record in records:
        if record.get('stage') not in ('bench_network','bench_metadata'):
            continue
        finish=int(record['monotonic_ns'])
        begin=finish-int(record['elapsed_us'])*1000
        left,right=max(begin,start),min(finish,end)
        if left<right: spans.append((left,right))
    merged=[]
    for left,right in sorted(spans):
        if merged and left<=merged[-1][1]:
            merged[-1]=(merged[-1][0],max(right,merged[-1][1]))
        else: merged.append((left,right))
    return sum(right-left for left,right in merged)/1e6


def summarize(begin, end, lines):
    scopes = defaultdict(list)
    intents = defaultdict(set)
    stages = defaultdict(list)
    burst = None
    for line in lines:
        if 'execution_bench_burst:' in line:
            burst = dict(PAIR.findall(line))
        if 'execution_boundary:' not in line:
            continue
        match = re.search(r'intent (\d+) execution_boundary:', line)
        fields = dict(PAIR.findall(line))
        if not match or 'scope' not in fields:
            continue
        scopes[fields['scope']].append(line)
        intents[int(match[1])].add(fields['scope'])
        if fields.get('stage') in ('bench_network', 'bench_metadata', 'execution_commit', 'settlement_commit'):
            if 'elapsed_us' in fields:
                stages[fields['stage']].append(int(fields['elapsed_us'])/1000)
            for part in ('db_wait_us','db_apply_us','db_commit_us'):
                if part in fields: stages[part].append(int(fields[part])/1000)

    def sending_scope(intent):
        candidates = []
        for scope in intents[intent]:
            sends = [int(dict(PAIR.findall(line))['monotonic_ns']) for line in scopes[scope]
                     if 'stage=http_transport_start ' in line]
            if sends:
                candidates.append((min(sends), scope))
        return min(candidates)[1] if candidates else None

    config = begin['config']
    queues = []
    burst_sends = []
    for intent in range(1, config['count']+1):
        scope = sending_scope(intent)
        records = [dict(PAIR.findall(line)) for line in scopes[scope]] if scope else []
        for stage, target in [('execution_start',queues),('http_transport_start',burst_sends)]:
            points = [int(r['monotonic_ns']) for r in records if r['stage']==stage and burst and r.get('process_epoch_ns')==burst.get('process_epoch_ns')]
            target.append((min(points)-int(burst['monotonic_ns']))/1e6 if points else None)
    pairs = []
    for first in range(1, config['count']):
        a, b = sending_scope(first), sending_scope(first+1)
        item = {"pair": first, "serial_under_300ms": None, "local_under_30ms": None}
        if a is None or b is None:
            item.update(status='unavailable', reason='one or both signals did not submit')
        else:
            measured = analyze(scopes[a]+scopes[b], a, b)
            item.update(measured)
            item.pop('eligibility', None)
            item['boundary'] = 'synthetic venue invocation'
            network = [int(dict(PAIR.findall(line))['elapsed_us'])/1000 for line in scopes[a]
                       if 'stage=bench_network ' in line]
            eligible = config['path'] == 'matched'
            if not eligible:
                item['serial_under_300ms'] = None
            elapsed = item.get('first_start_to_second_transport_ms')
            local = None
            if eligible and item.get('path')=='serial' and elapsed is not None and network:
                first_records=[dict(PAIR.findall(line)) for line in scopes[a]]
                second_records=[dict(PAIR.findall(line)) for line in scopes[b]]
                start=min(int(r['monotonic_ns']) for r in first_records if r['stage']=='execution_start')
                second_send=min(int(r['monotonic_ns']) for r in second_records if r['stage']=='http_transport_start')
                waits=first_records+[r for r in second_records if r['stage']=='bench_metadata']
                union=wait_union_ms(waits,start,second_send)
                item['simulated_wait_union_ms']=union
                local=elapsed-union
            item['measured_first_network_wait_ms'] = network[0] if network else None
            item['serial_local_ms'] = local
            item['local_under_30ms'] = local < 30 if local is not None else None
        pairs.append(item)
    serial = [p for p in pairs if p['serial_under_300ms'] is not None]
    overlaps = [p for p in pairs if p.get('path')=='overlap_or_incomplete']
    transitions = []
    if config['path']=='fak_gtd':
        for intent in range(1, config['count']+1):
            records = [dict(PAIR.findall(line)) for scope in intents[intent] for line in scopes[scope]]
            starts = [int(r['monotonic_ns']) for r in records if r['stage']=='execution_start']
            sends = sorted(int(r['monotonic_ns']) for r in records if r['stage']=='http_transport_start')
            transitions.append((sends[1]-min(starts))/1e6 if len(sends)==2 and starts else None)
    return {"case": begin['case'], "config": config, "ledger": end,
            "burst_commit_to_execution": distribution(queues), "burst_commit_to_transport": distribution(burst_sends),
            "serial_pairs": len(serial), "serial_under_300": sum(p['serial_under_300ms'] for p in serial),
            "overlap_or_incomplete_pairs": len(overlaps),
            "missing_pairs": sum(p['status']=='unavailable' for p in pairs),
            "serial_elapsed": distribution(p.get('first_start_to_second_transport_ms') for p in serial),
            "serial_local": distribution(p.get('serial_local_ms') for p in serial),
            "overlap_elapsed": distribution(p.get('first_start_to_second_transport_ms') for p in overlaps),
            "stages": {k: distribution(v) for k,v in stages.items()},
            "fak_start_to_gtd_transport": distribution(transitions),
            "fak_gtd_missing": sum(v is None for v in transitions), "pairs": pairs}


def parse(lines):
    cases = []
    current = None
    for line in lines:
        if 'execution_bench_begin: ' in line:
            if current is not None:
                raise ValueError('previous benchmark did not finish')
            current = (json.loads(line.split('execution_bench_begin: ',1)[1]), [])
        elif 'execution_bench_end: ' in line:
            if current is None:
                raise ValueError('missing benchmark start')
            end=json.loads(line.split('execution_bench_end: ',1)[1])
            if end['case']!=current[0]['case'] or end['config']!=current[0]['config']:
                raise ValueError('mismatched benchmark boundaries')
            cases.append(summarize(current[0],end,current[1]))
            current=None
        elif current is not None:
            current[1].append(line)
    if current is not None or not cases:
        raise ValueError('incomplete or empty benchmark log')
    return {"scope":"offline real SQLite/runner; simulated venue, metadata and signing; not production latency",
            "pairing":"adjacent synthetic signals, all committed before runner starts; failures and expiry retained",
            "cases":cases}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input')
    parser.add_argument('--output',required=True)
    args=parser.parse_args()
    with open(args.input) as source:
        report=parse(source)
    with open(args.output,'w') as target:
        json.dump(report,target,ensure_ascii=False,indent=2)
        target.write('\n')
    print(f"Wrote {len(report['cases'])} offline cases")


if __name__=='__main__':
    main()
