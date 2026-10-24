// VeloKV dashboard: listens to /api/stream (server-sent events) and redraws on every update.
// Falls back to polling /api/status if the stream drops.

const $ = (id) => document.getElementById(id);
const fmt = (n, digits = 0) =>
  Number(n).toLocaleString(undefined, { maximumFractionDigits: digits, minimumFractionDigits: digits });

// Escapes text before inserting it into HTML.
function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}

// Draws a sparkline of the values into an SVG element (viewBox 300 x 40).
function sparkline(svg, values) {
  if (!values || values.length < 2) {
    svg.innerHTML = "";
    return;
  }
  const max = Math.max(...values, 1e-9);
  const step = 300 / (values.length - 1);
  const d = values
    .map((v, i) => `${i === 0 ? "M" : "L"}${(i * step).toFixed(1)},${(38 - (v / max) * 36).toFixed(1)}`)
    .join(" ");
  svg.innerHTML = `<path d="${d}"/>`;
}

// Rebuilds the node cards from the latest status.
function renderNodes(nodes) {
  $("nodes").innerHTML = nodes
    .map(
      (n) => `
      <div class="node">
        <div class="title"><span class="dot ${n.up ? "up" : ""}"></span>${esc(n.nodeId)}
          <span class="sub">${esc(n.address)}</span></div>
        <dl>
          <dt>Status</dt><dd>${n.up ? "up " + fmt(n.uptimeSeconds) + " s" : "unreachable"}</dd>
          <dt>Ops / s</dt><dd>${fmt(n.opsPerSecond)}</dd>
          <dt>p50 / p99</dt><dd>${fmt(n.p50Millis, 2)} / ${fmt(n.p99Millis, 2)} ms</dd>
          <dt>Requests</dt><dd>${fmt(n.opsTotal)}</dd>
          <dt>Errors</dt><dd>${fmt(n.errorsTotal)}</dd>
        </dl>
      </div>`
    )
    .join("");
}

// Rebuilds the shard table from the latest status.
function renderShards(shards) {
  $("shards").innerHTML = shards
    .map(
      (s) => `
      <tr>
        <td>${s.shardId}</td>
        <td>${esc(s.leader)}</td>
        <td>${fmt(s.term)}</td>
        <td>${fmt(s.commitIndex)}</td>
        <td>${fmt(s.lastApplied)}</td>
        <td>${fmt(s.sstables)}</td>
        <td>${s.replicas.map((r) => `<span class="role ${esc(r.role)}">${esc(r.nodeId)} ${esc(r.role.toLowerCase())}</span>`).join("")}</td>
      </tr>`
    )
    .join("");
}

// Updates every part of the page.
function render(view) {
  $("ops").textContent = fmt(view.opsPerSecond);
  $("p99").textContent = fmt(view.p99Millis, 2);
  const up = view.nodes.filter((n) => n.up).length;
  $("up").textContent = up;
  $("upUnit").textContent = `of ${view.nodes.length}`;
  const led = view.shards.filter((s) => s.leader !== "-").length;
  $("led").textContent = led;
  $("ledUnit").textContent = `of ${view.shards.length}`;
  sparkline($("opsSpark"), view.opsHistory);
  sparkline($("p99Spark"), view.p99History);
  renderNodes(view.nodes);
  renderShards(view.shards);
  $("updated").textContent = view.updatedAtMillis ? new Date(view.updatedAtMillis).toLocaleTimeString() : "-";
}

// Shows the connection state in the header.
function setConnection(state) {
  const el = $("conn");
  el.className = "pill " + (state === "live" ? "live" : state === "down" ? "down" : "");
  el.textContent = state === "live" ? "live" : state === "down" ? "reconnecting…" : "connecting…";
}

// Connects to the event stream; on failure polls once and retries after a pause.
function connect() {
  const source = new EventSource("api/stream");
  source.addEventListener("status", (e) => {
    setConnection("live");
    render(JSON.parse(e.data));
  });
  source.onerror = () => {
    setConnection("down");
    source.close();
    fetch("api/status").then((r) => r.json()).then(render).catch(() => {});
    setTimeout(connect, 3000);
  };
}

connect();
