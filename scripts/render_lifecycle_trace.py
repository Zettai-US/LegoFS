#!/usr/bin/env python3
"""Render deterministic, self-contained lifecycle trace views."""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path
from typing import Any


def load(path: Path) -> list[dict[str, Any]]:
    events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]
    if not events:
        raise ValueError("empty lifecycle trace")
    previous = 0
    for event in events:
        if event.get("schema_version") != "legofs.lifecycle.v1":
            raise ValueError("unexpected lifecycle trace schema")
        seq = int(event["seq"])
        if seq <= previous:
            raise ValueError("trace sequence is not strictly increasing")
        previous = seq
    return events


def page(title: str, subtitle: str, columns: list[tuple[str, str]], rows: list[dict[str, Any]]) -> str:
    data = json.dumps(rows, sort_keys=True, separators=(",", ":")).replace("</", "<\\/")
    column_json = json.dumps(columns, separators=(",", ":"))
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{html.escape(title)}</title><style>
:root{{--bg:#0b1020;--panel:#131b30;--ink:#e8eefc;--muted:#95a4c4;--line:#2b3856;--accent:#78a6ff;--bad:#ff7b86}}
*{{box-sizing:border-box}} body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace}}
main{{max-width:1500px;margin:auto;padding:24px}} h1{{font:700 24px/1.2 system-ui;margin:0 0 6px}} p{{color:var(--muted);margin:0 0 18px}}
input{{width:100%;padding:10px 12px;margin-bottom:14px;color:var(--ink);background:var(--panel);border:1px solid var(--line);border-radius:6px}}
.wrap{{overflow:auto;border:1px solid var(--line);border-radius:8px}} table{{width:100%;border-collapse:collapse;background:var(--panel)}}
th,td{{padding:8px 10px;border-bottom:1px solid var(--line);text-align:left;white-space:nowrap}} th{{position:sticky;top:0;background:#1a2540;color:var(--accent)}}
tr[data-fault="true"] td{{color:#ffd48a}} tr[data-error="true"] td{{background:#341b2a;color:#ffd5da}} .count{{margin:8px 0;color:var(--muted)}}
</style></head><body><main><h1>{html.escape(title)}</h1><p>{html.escape(subtitle)}</p>
<input id="filter" placeholder="Filter op_id, file, extent, owner, failpoint, error, event…" autofocus><div class="count" id="count"></div>
<div class="wrap"><table><thead><tr id="head"></tr></thead><tbody id="body"></tbody></table></div></main>
<script>const DATA={data};const COLUMNS={column_json};
const esc=v=>String(v??"").replace(/[&<>\"]/g,c=>({{"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}}[c]));
const head=document.getElementById("head"),body=document.getElementById("body"),filter=document.getElementById("filter"),count=document.getElementById("count");
COLUMNS.forEach(([key,label])=>head.insertAdjacentHTML("beforeend",`<th>${{esc(label)}}</th>`));
function render(){{const q=filter.value.toLowerCase();const visible=DATA.filter(row=>JSON.stringify(row).toLowerCase().includes(q));body.innerHTML=visible.map(row=>`<tr data-fault="${{Boolean(row.fault_point)}}" data-error="${{Boolean(row.error)}}">${{COLUMNS.map(([key])=>`<td>${{esc(row[key])}}</td>`).join("")}}</tr>`).join("");count.textContent=`${{visible.length}} / ${{DATA.length}} events`;}}
filter.addEventListener("input",render);render();</script></body></html>
"""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    events = load(args.trace)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    timeline_columns = [
        ("seq", "seq"), ("actor", "actor"), ("event", "event"), ("op_id", "op"),
        ("file_id", "file"), ("logical_range", "range"), ("extent_id", "extent"),
        ("state_from", "from"), ("state_to", "to"), ("result", "result"),
        ("fault_point", "failpoint"), ("error", "error"),
    ]
    extent_columns = [
        ("seq", "seq"), ("extent_id", "extent"), ("extent_generation", "generation"),
        ("file_id", "file"), ("logical_range", "range"), ("owner", "owner"),
        ("lease_epoch", "lease epoch"), ("state_from", "from"), ("state_to", "to"),
        ("persist_state", "persist"), ("fenced", "fenced"), ("event", "event"),
    ]
    recovery_columns = [
        ("seq", "seq"), ("event", "event"), ("fault_point", "failpoint"),
        ("op_id", "op"), ("layout_epoch", "layout epoch"), ("wal_lsn", "WAL LSN"),
        ("snapshot_lsn", "snapshot LSN"), ("extent_id", "extent"),
        ("state_to", "state"), ("persist_state", "persist"), ("result", "result"),
        ("error", "error"),
    ]
    extent_rows = [event for event in events if int(event["extent_id"]) != 0]
    recovery_rows = [
        event for event in events
        if event["fault_point"]
        or any(token in event["event"] for token in ("restart", "recover", "persist", "commit", "publish"))
    ]
    outputs = {
        "timeline.html": page(
            "LegoFS Lifecycle Timeline",
            "Client/control/backend/recovery events from the checker input trace.",
            timeline_columns,
            events,
        ),
        "extent-map.html": page(
            "LegoFS Extent Map",
            "Extent ownership, generation, lease, persistence, fence, and reuse transitions.",
            extent_columns,
            extent_rows,
        ),
        "recovery-cut.html": page(
            "LegoFS Recovery Cut",
            "Fault, persist, commit, publish, and restart events; WAL fields remain zero for the independent lifecycle state file.",
            recovery_columns,
            recovery_rows,
        ),
    }
    for name, contents in outputs.items():
        (args.output_dir / name).write_text(contents, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
