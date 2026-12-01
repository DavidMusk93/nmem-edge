#!/usr/bin/env python3
"""Probe an nmem owner's MCP contract and diff it against a pinned fixture.

The edge pins the owner's `tools/list` contract in
`tests/fixtures/upstream-tools-list-<version>.json`. When the owner publishes a
new version, this script turns "what changed upstream" into a reviewable diff
instead of a guess.

Usage:

    NMEM_EDGE_OWNER_MCP_URL=http://100.64.0.10:14242/mcp/ \
    NMEM_EDGE_OWNER_API_KEY_FILE=/path/to/owner-api-key \
        scripts/check-owner-contract.py [--write tests/fixtures/upstream-tools-list-<v>.json]

Exit codes: 0 identical, 2 drift, 1 probe or input failure.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import urllib.error
import urllib.request

FIXTURE_DIR = pathlib.Path(__file__).resolve().parent.parent / "tests" / "fixtures"
PROTOCOL_VERSION = "2024-11-05"


def api_key() -> str | None:
    from_file = os.environ.get("NMEM_EDGE_OWNER_API_KEY_FILE")
    if from_file:
        return pathlib.Path(from_file).read_text(encoding="utf-8").strip()
    return os.environ.get("NMEM_EDGE_OWNER_API_KEY") or None


def request(endpoint: str, payload: dict, session: str | None, key: str | None) -> tuple[str | None, str]:
    headers = {
        "content-type": "application/json",
        "accept": "application/json, text/event-stream",
        "user-agent": "nmem-edge-contract-probe/1",
    }
    if key:
        headers["x-nmem-api-key"] = key
    if session:
        headers["mcp-session-id"] = session
    http = urllib.request.Request(
        endpoint, data=json.dumps(payload).encode(), headers=headers, method="POST"
    )
    with urllib.request.urlopen(http, timeout=30) as response:
        return response.headers.get("mcp-session-id"), response.read().decode()


def decode(body: str) -> dict:
    for line in body.splitlines():
        line = line[5:].strip() if line.startswith("data:") else line.strip()
        if line.startswith("{"):
            return json.loads(line)
    raise ValueError(f"response is not JSON or SSE JSON: {body[:200]!r}")


def probe(endpoint: str) -> tuple[dict, list[dict]]:
    key = api_key()
    session, body = request(
        endpoint,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "nmem-edge-contract-probe", "version": "1"},
            },
        },
        None,
        key,
    )
    init = decode(body)
    if "error" in init:
        raise ValueError(f"initialize failed: {init['error']}")
    session = session or init.get("result", {}).get("sessionId")
    request(endpoint, {"jsonrpc": "2.0", "method": "notifications/initialized"}, session, key)
    _, body = request(endpoint, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}, session, key)
    listed = decode(body)
    if "error" in listed:
        raise ValueError(f"tools/list failed: {listed['error']}")
    return init.get("result", {}), listed.get("result", {}).get("tools", [])


def canonical(tools: list[dict]) -> str:
    ordered = sorted(tools, key=lambda tool: tool["name"])
    return json.dumps({"tools": ordered}, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def diff_graph(added: int, removed: int, changed: int, same: int) -> str:
    return (
        "[owner tools/list] --> [pinned fixture]\n"
        "         |                    |\n"
        "         +------ compare -----+\n"
        "                    |\n"
        "        +-----------+-----------+\n"
        "        |           |           |\n"
        f"   [added {added}]  [removed {removed}]  [changed {changed}]\n"
        f"        +-- unchanged: {same} --+\n"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--write",
        metavar="PATH",
        help="write the probed contract as a normalized fixture",
    )
    parser.add_argument(
        "--fixture",
        metavar="PATH",
        help="pinned fixture to compare against; defaults to the version the owner reports",
    )
    args = parser.parse_args()

    endpoint = os.environ.get("NMEM_EDGE_OWNER_MCP_URL")
    if not endpoint:
        print("NMEM_EDGE_OWNER_MCP_URL is required", file=sys.stderr)
        return 1

    try:
        info, live = probe(endpoint)
    except (urllib.error.URLError, ValueError, OSError) as error:
        print(f"probe failed: {error}", file=sys.stderr)
        return 1

    version = str((info.get("serverInfo") or {}).get("version", "unknown"))
    fixture = pathlib.Path(args.fixture) if args.fixture else None
    if fixture is None:
        pinned = sorted(FIXTURE_DIR.glob("upstream-tools-list-*.json"))
        exact = [path for path in pinned if path.stem.endswith(f"-{version}")]
        fixture = exact[0] if exact else (pinned[-1] if pinned else None)

    live_by = {tool["name"]: tool for tool in live}
    pinned_by: dict[str, dict] = {}
    if fixture and fixture.exists():
        pinned_by = {
            tool["name"]: tool
            for tool in json.loads(fixture.read_text(encoding="utf-8"))["tools"]
        }

    added = sorted(set(live_by) - set(pinned_by))
    removed = sorted(set(pinned_by) - set(live_by))
    changed = [
        name
        for name in sorted(set(live_by) & set(pinned_by))
        if json.dumps(live_by[name], sort_keys=True) != json.dumps(pinned_by[name], sort_keys=True)
    ]
    same = len(set(live_by) & set(pinned_by)) - len(changed)

    print(f"owner version: {version}")
    print(f"owner tools: {len(live)}")
    print(f"pinned fixture: {fixture if fixture else 'none'}")
    print(diff_graph(len(added), len(removed), len(changed), same))
    for label, names in (("added", added), ("removed", removed), ("changed", changed)):
        if names:
            print(f"{label}: {', '.join(names)}")

    if args.write:
        target = pathlib.Path(args.write)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(canonical(live), encoding="utf-8")
        print(f"wrote {target}")

    return 0 if not (added or removed or changed) else 2


if __name__ == "__main__":
    raise SystemExit(main())
