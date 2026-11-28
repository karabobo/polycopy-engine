#!/usr/bin/env python3
"""Render local function references from rustc -Zunpretty=thir-flat as Graphviz DOT.

Group implementation modules below each application or venue component. Includes
constructors and function items passed as arguments. Dynamic dispatch, type-only
imports, SQL, process wiring and external crates require separate inspection.
"""
import argparse
from graphlib import CycleError, TopologicalSorter
import json
import re
import sys

LOCAL = re.compile(r'DefId\(0:\d+ ~ polycopy_engine\[\w+\]::([^)]*)\)')


def component(path):
    parts = path.split("::")
    if len(parts) == 1:
        return "lib"
    return "::".join(parts[:2]) if parts[0] in ("copytrading", "venue") else parts[0]


def dependencies(lines):
    nodes = set()
    edges = set()
    owner = None
    function_type = False
    for line in lines:
        if line.startswith("DefId("):
            match = LOCAL.match(line)
            owner = component(match[1]) if match else None
            if owner:
                nodes.add(owner)
        elif function_type and owner:
            match = LOCAL.search(line)
            if match:
                target = component(match[1])
                if target != owner:
                    edges.add((owner, target))
                    nodes.add(target)
        function_type = line.strip().endswith("FnDef(")
    if not edges:
        raise ValueError("no local function references found; check rustc THIR format")
    return nodes, edges


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail on a component cycle")
    args = parser.parse_args()
    nodes, edges = dependencies(sys.stdin)
    if args.check:
        graph = TopologicalSorter()
        for caller, callee in sorted(edges):
            graph.add(caller, callee)
        try:
            graph.prepare()
        except CycleError as error:
            parser.exit(1, "component cycle: " + " -> ".join(error.args[1]) + "\n")
    print("digraph module_dependencies {")
    print("  rankdir=LR;")
    for node in sorted(nodes):
        print(f"  {json.dumps(node)};")
    for caller, callee in sorted(edges):
        print(f"  {json.dumps(caller)} -> {json.dumps(callee)};")
    print("}")


if __name__ == "__main__":
    main()
