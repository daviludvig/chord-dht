"""The ring, live in a browser: python3 -m tools.viz [--node HOST:PORT] [--port 8080]

Serves one HTML page (inline SVG and JavaScript, no external assets) and GET /ring.json,
which the page polls every second. Standard library only.

/ring.json asks STATE of every node it knows (the --node bootstrap, the ports of
run/ring.json, and every successor the nodes name), all at once, each with the short
RPC timeout, so a crashed node costs one timeout and not one per node. A port that is
listed or named but does not answer is a dead node. ?key=NAME marks the owner and the
replica set of NAME among the nodes that answer.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT, M, REPLICATION_FACTOR, RING_SIZE, RPC_TIMEOUT  # noqa: E402
from chord.core.ids import chord_hash, node_id  # noqa: E402
from chord.core.noderef import NodeRef  # noqa: E402
from chord.core.wire import CallFailed, RemoteError, call  # noqa: E402

DEFAULT_VIZ_PORT = 8080
MAX_ROUNDS = 4         # discovery rounds: ring.json first, then nodes named by the answers
MAX_KEY_CHARS = 200


def run_dir() -> Path:
    return Path(os.environ.get("RING_RUN_DIR") or ROOT / "run").resolve()


def listed_ports() -> list[int]:
    """The ports scripts/ring.py started, killed ones included: it never forgets a node."""
    try:
        data = json.loads((run_dir() / "ring.json").read_text())
    except (OSError, ValueError):
        return []
    nodes = data.get("nodes", data) if isinstance(data, dict) else {}
    return sorted(int(p) for p in nodes if str(p).isdigit())


def _ask(addr: tuple[str, int], timeout: float):
    try:
        return addr, call(addr[0], addr[1], {"op": "STATE"}, timeout)
    except (CallFailed, RemoteError):
        return addr, None


def _valid(st: dict) -> bool:
    try:
        NodeRef.from_json(st["node"])
        return bool(st["successors"]) and all(NodeRef.from_json(s) for s in st["successors"])
    except (KeyError, TypeError, ValueError):
        return False


def key_info(name: str, live_ids: list[int]) -> dict:
    """Owner and replica set of `name` among the live nodes (PROTOCOL §2.3): the owner is the
    first node at or after the key's id, the replicas are the next R - 1 clockwise."""
    kid = chord_hash(name)
    ring = sorted(live_ids)
    info = {"name": name, "id": kid, "owner": None, "replicas": []}
    if ring:
        start = next((i for i, x in enumerate(ring) if x >= kid), 0)
        picked = [ring[(start + k) % len(ring)] for k in range(min(REPLICATION_FACTOR, len(ring)))]
        info["owner"], info["replicas"] = picked[0], picked
    return info


def snapshot(bootstrap: tuple[str, int], extra_ports: list[int] | None = None, key: str | None = None,
             timeout: float = RPC_TIMEOUT) -> dict:
    """The picture of the ring right now, as the page needs it."""
    host = bootstrap[0]
    to_ask = {bootstrap} | {(host, p) for p in (extra_ports or [])}
    listed = set(to_ask)
    states: dict[tuple[str, int], dict] = {}
    unanswered: set[tuple[str, int]] = set()
    with ThreadPoolExecutor(max_workers=16) as pool:
        for _ in range(MAX_ROUNDS):
            batch = sorted(to_ask - states.keys() - unanswered)
            if not batch:
                break
            for addr, st in pool.map(lambda a: _ask(a, timeout), batch):
                if st is not None and _valid(st):
                    states[addr] = st
                else:
                    unanswered.add(addr)
            # successors the nodes name, so a ring not started by ring.py still shows whole
            to_ask = {(s["host"], s["port"]) for st in states.values() for s in st["successors"]}

    live = {}  # id -> state
    for st in states.values():
        live[st["node"]["id"]] = st
    # where a node that does not answer sits: the id the other nodes gave it, else the default
    refs = {(s["host"], s["port"]): s["id"] for st in states.values() for s in st["successors"]}
    refs |= {(st["predecessor"]["host"], st["predecessor"]["port"]): st["predecessor"]["id"]
             for st in states.values() if st.get("predecessor")}
    dead_addrs = {a for a in unanswered if a in listed or a in refs}
    dead: dict[int, tuple[str, int]] = {}
    for addr in dead_addrs:
        dead.setdefault(refs.get(addr, node_id(*addr)), addr)
    for st in states.values():  # a successor that is named but absent from the answers
        s = st["successors"][0]
        if s["id"] not in live:
            dead.setdefault(s["id"], (s["host"], s["port"]))

    nodes = []
    for nid in sorted(live):
        st = live[nid]
        pred = st.get("predecessor")
        nodes.append({"id": nid, "host": st["node"]["host"], "port": st["node"]["port"], "alive": True,
                      "predecessor": pred["id"] if pred else None,
                      "successors": [s["id"] for s in st["successors"]],
                      "successor": st["successors"][0]["id"],
                      "items": st.get("items", {"primary": 0, "replica": 0})})
    for nid in sorted(dead):
        if nid not in live:
            nodes.append({"id": nid, "host": dead[nid][0], "port": dead[nid][1], "alive": False})

    # the walk of Client.ring over the answers already in hand: follow successors[0] from the lowest id
    order, stopped = [], None
    if live:
        start = min(live)
        cur = start
        while True:
            order.append(cur)
            nxt = live[cur]["successors"][0]["id"]
            if nxt == start:
                break
            if nxt not in live:
                stopped = f"n{cur} points at n{nxt}, which does not answer"
                break
            if nxt in order:
                stopped = f"n{nxt} came back before n{start}: the successors form a loop"
                break
            cur = nxt
    return {"time": time.time(), "m": M, "ring_size": RING_SIZE, "nodes": nodes,
            "walk": {"order": order, "complete": bool(live) and stopped is None, "stopped": stopped},
            "key": key_info(key, list(live)) if key else None,
            "error": None if live else "no node answers STATE"}


PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Chord ring</title>
<style>
:root { --blue:#1F5FAD; --red:#BF0040; --green:#006600; --ink:#111; --grey:#9a9a9a; --bg:#fff; }
* { box-sizing: border-box; }
body { margin:0; font:15px/1.4 system-ui, sans-serif; color:var(--ink); background:var(--bg);
       display:flex; flex-direction:column; align-items:center; min-height:100vh; }
header { width:100%; max-width:860px; padding:14px 16px 0; display:flex; flex-wrap:wrap; gap:10px 16px;
         align-items:center; justify-content:space-between; }
h1 { font-size:18px; margin:0; font-weight:650; }
form { display:flex; gap:6px; align-items:center; }
input { font:inherit; padding:4px 8px; border:1px solid var(--grey); border-radius:6px; width:170px; }
button { font:inherit; padding:4px 10px; border:1px solid var(--grey); border-radius:6px; background:#f4f4f4; cursor:pointer; }
#status { width:100%; max-width:860px; padding:4px 16px 0; min-height:24px; font-size:14px; }
#status.ok { color:var(--green); } #status.bad { color:var(--red); }
svg { width:100%; max-width:1060px; height:auto; }  /* room for the labels left and right of the ring */
.legend { display:flex; flex-wrap:wrap; gap:6px 18px; padding:0 16px 16px; font-size:13px; max-width:860px; }
.legend i { display:inline-block; width:12px; height:12px; border-radius:50%; margin-right:5px; vertical-align:-1px; border:2px solid var(--ink); }
text { font-family:system-ui, sans-serif; }
</style></head><body>
<header><h1>Chord ring</h1>
<form id="f"><label for="k">key</label><input id="k" placeholder="kw:curiosity" autocomplete="off"><button>mark</button></form></header>
<div id="status"></div>
<svg id="svg" viewBox="-130 0 1060 780" role="img" aria-label="The Chord ring"></svg>
<div class="legend">
<span><i style="background:#fff"></i>live node</span>
<span><i style="border-color:var(--red);background:#fde6ee"></i>crashed (does not answer)</span>
<span><i style="border-color:var(--blue);background:var(--blue)"></i>owner / replica of the key</span>
<span>&rarr; successor, as the node sees it</span>
</div>
<script>
const NS = "http://www.w3.org/2000/svg", CX = 400, CY = 360, R = 240, NR = 19, LABEL_H = 32;
const BLUE = "#1F5FAD", RED = "#BF0040", GREEN = "#006600", GREY = "#9a9a9a";
const svg = document.getElementById("svg"), statusEl = document.getElementById("status");
const input = document.getElementById("k");
let key = new URLSearchParams(location.search).get("key") || "";
input.value = key;
document.getElementById("f").addEventListener("submit", e => {
  e.preventDefault(); key = input.value.trim();
  const u = new URL(location); key ? u.searchParams.set("key", key) : u.searchParams.delete("key");
  history.replaceState(null, "", u); tick(true);
});
const esc = s => String(s).replace(/[&<>"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const rad = (x, size) => (90 - 360 * x / size) * Math.PI / 180;       // node x at 90 - 360x/256 degrees
const pt = (a, r) => [CX + r * Math.cos(a), CY - r * Math.sin(a)];
const side = a => Math.cos(a) < 0 ? "end" : "start";   // labels grow away from the ring
const f = n => n.toFixed(1);

function draw(d) {
  const size = d.ring_size, byId = Object.fromEntries(d.nodes.map(n => [n.id, n]));
  const hi = new Set(d.key ? d.key.replicas : []);
  let s = `<defs><marker id="ah" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
    <path d="M0,0 L10,5 L0,10 z" fill="#222"/></marker>
    <marker id="ahd" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
    <path d="M0,0 L10,5 L0,10 z" fill="${RED}"/></marker></defs>`;
  s += `<circle cx="${CX}" cy="${CY}" r="${R}" fill="none" stroke="${GREY}" stroke-width="1.5" opacity=".55"/>`;
  // successor arrows: an arc of the ring from each live node to its successor
  for (const n of d.nodes) {
    if (!n.alive || n.successor === n.id) continue;
    const a0 = rad(n.id, size), a1 = rad(n.successor, size), trim = (NR + 5) / R;
    const dist = (n.successor - n.id + size) % size, span = dist / size * 2 * Math.PI;
    if (span < 2.2 * trim) continue;
    const [x0, y0] = pt(a0 - trim, R), [x1, y1] = pt(a1 + trim, R);
    const dead = byId[n.successor] && !byId[n.successor].alive;
    s += `<path d="M${f(x0)},${f(y0)} A${R},${R} 0 ${dist > size / 2 ? 1 : 0} 1 ${f(x1)},${f(y1)}" fill="none"
      stroke="${dead ? RED : "#222"}" stroke-width="2.6" ${dead ? 'stroke-dasharray="7 5"' : ""}
      marker-end="url(#${dead ? "ahd" : "ah"})"/>`;
  }
  if (d.key) {                                   // where the key itself sits on the ring
    const a = rad(d.key.id, size), [kx, ky] = pt(a, R), [tx, ty] = pt(a, R + 42);
    s += `<path d="M${f(kx)},${f(ky - 8)} l8,8 l-8,8 l-8,-8 z" fill="${BLUE}"/>
      <text x="${f(tx)}" y="${f(ty + 4)}" text-anchor="${side(a)}" font-size="13" fill="${BLUE}">${esc(d.key.name)} = ${d.key.id}</text>`;
  }
  // A node too close to one already placed goes on an inner track, so no circle hides another.
  const at = {}, placed = [];
  for (const n of [...d.nodes].sort((p, q) => p.id - q.id)) {
    let [x, y] = pt(rad(n.id, size), R);
    if (placed.some(([px, py]) => Math.hypot(px - x, py - y) < 2 * NR + 3)) [x, y] = pt(rad(n.id, size), R - 2 * NR - 8);
    placed.push([x, y]); at[n.id] = [x, y];
  }
  const labels = [];
  for (const n of d.nodes) {
    const a = rad(n.id, size), [x, y] = at[n.id], [lx, ly] = pt(a, R + NR + 10);
    const lift = 16 * Math.sin(a), on = hi.has(n.id), owner = d.key && d.key.owner === n.id;
    const stroke = !n.alive ? RED : on ? BLUE : "#111", fill = !n.alive ? "#fde6ee" : on ? BLUE : "#fff";
    const ink = !n.alive ? RED : on ? "#fff" : "#111";
    s += `<circle cx="${f(x)}" cy="${f(y)}" r="${NR}" fill="${fill}" stroke="${stroke}" stroke-width="${owner ? 5 : 2.5}"/>
      <text x="${f(x)}" y="${f(y + 6)}" text-anchor="middle" font-size="17" font-weight="650" fill="${ink}">${n.id}</text>`;
    let l1 = ":" + n.port, l2 = "", col = "#444";
    if (!n.alive) { l2 = "crashed"; col = RED; }
    else { l2 = `${n.items.primary} primary · ${n.items.replica} replica`; if (on) l1 += owner ? " · owner" : " · replica"; }
    labels.push({x, y, lx, ly: ly - lift, y0: ly - lift, anchor: side(a), l1, l2, c1: on ? BLUE : col, c2: col, bold: on});
  }
  // Nodes with close ids get labels in the same place: move them apart, top to bottom,
  // and join a moved label to its node with a thin line.
  labels.sort((p, q) => p.ly - q.ly);
  for (let i = 0; i < labels.length; i++)
    for (let j = 0; j < i; j++) {
      const p = labels[j], q = labels[i];
      if (p.anchor === q.anchor && Math.abs(p.lx - q.lx) < 150 && q.ly - p.ly < LABEL_H) q.ly = p.ly + LABEL_H;
    }
  for (const b of labels) {
    const dx = b.lx - b.x, dy = b.ly - 14 - b.y, len = Math.hypot(dx, dy);
    if ((b.ly - b.y0 > 4 || len > 2 * NR + 30) && len > NR)   // from the circle's edge to the label
      s += `<line x1="${f(b.x + dx / len * NR)}" y1="${f(b.y + dy / len * NR)}" x2="${f(b.lx)}" y2="${f(b.ly - 14)}" stroke="${GREY}" stroke-width="1"/>`;
    s += `<text x="${f(b.lx)}" y="${f(b.ly - 3)}" text-anchor="${b.anchor}" font-size="12.5" fill="${b.c1}" font-weight="${b.bold ? 650 : 400}">${esc(b.l1)}</text>
      <text x="${f(b.lx)}" y="${f(b.ly + 12)}" text-anchor="${b.anchor}" font-size="12.5" fill="${b.c2}">${esc(b.l2)}</text>`;
  }
  svg.innerHTML = s;
  const live = d.nodes.filter(n => n.alive).length, dead = d.nodes.length - live;
  if (d.error) { statusEl.className = "bad"; statusEl.textContent = d.error; }
  else if (d.walk.complete) { statusEl.className = "ok"; statusEl.textContent =
    `ring closed: ${live} node${live === 1 ? "" : "s"} answering` + (dead ? `, ${dead} not answering` : ""); }
  else { statusEl.className = "bad"; statusEl.textContent = "ring open: " + d.walk.stopped; }
}

let timer = null;
async function tick(now) {
  clearTimeout(timer);
  try {
    const r = await fetch("/ring.json" + (key ? "?key=" + encodeURIComponent(key) : ""), {cache: "no-store"});
    draw(await r.json());
  } catch (e) { statusEl.className = "bad"; statusEl.textContent = "visualizer server not reachable"; }
  timer = setTimeout(tick, 1000);
}
tick();
</script></body></html>
"""


def make_handler(bootstrap: tuple[str, int]):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status: int, body: bytes, ctype: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            url = urlsplit(self.path)
            try:
                if url.path == "/":
                    self._send(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
                elif url.path == "/ring.json":
                    key = (parse_qs(url.query).get("key") or [""])[0].strip()[:MAX_KEY_CHARS] or None
                    body = json.dumps(snapshot(bootstrap, listed_ports(), key)).encode("utf-8")
                    self._send(200, body, "application/json")
                else:
                    self._send(404, b"not found\n", "text/plain; charset=utf-8")
            except (BrokenPipeError, ConnectionResetError):
                pass  # the browser went away mid-reply

        def log_message(self, fmt, *args) -> None:  # one line per poll would bury the terminal
            pass

    return Handler


def parse_addr(text: str) -> tuple[str, int]:
    host, sep, port = text.rpartition(":")
    if not sep or not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python3 -m tools.viz", description="Live picture of the Chord ring.")
    ap.add_argument("--node", type=parse_addr, default=(DEFAULT_HOST, DEFAULT_PORT), metavar="HOST:PORT",
                    help="a node to ask first (default %(default)s)")
    ap.add_argument("--port", type=int, default=DEFAULT_VIZ_PORT, help="HTTP port of the page (default %(default)s)")
    args = ap.parse_args(argv)
    try:
        server = ThreadingHTTPServer((DEFAULT_HOST, args.port), make_handler(args.node))
    except OSError as exc:
        print(f"viz: cannot listen on {DEFAULT_HOST}:{args.port}: {exc}", file=sys.stderr)
        return 1
    server.daemon_threads = True
    print(f"ring at http://{DEFAULT_HOST}:{args.port}/  (try ?key=kw:curiosity); Ctrl-C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
