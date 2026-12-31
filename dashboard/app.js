const el = (id) => document.getElementById(id);
const historyPoints = [];
let queue = [];
let paused = false;
let busy = false;
function renderQueue() {
  const term = el("filter").value.toLowerCase();
  const rows = queue.filter((item) =>
    Object.values(item).some((value) => value.toLowerCase().includes(term)),
  );
  const body = document.querySelector("tbody");
  body.replaceChildren();
  for (const item of rows) {
    const row = body.insertRow();
    for (const field of ["collection", "operation", "id", "mutation"])
      row.insertCell().textContent = item[field];
  }
  el("empty").hidden = rows.length > 0;
  el("empty").textContent = queue.length
    ? "No matching writes"
    : "The outbound queue is empty";
}
function graph() {
  const canvas = el("chart");
  const n = Number(el("window").value);
  const values = historyPoints.slice(-n);
  const w = canvas.clientWidth,
    h = canvas.clientHeight;
  const scale = window.devicePixelRatio || 1;
  canvas.width = w * scale;
  canvas.height = h * scale;
  const ctx = canvas.getContext("2d");
  ctx.scale(scale, scale);
  const peak = Math.max(0, ...values);
  el("peak").textContent = "Peak · " + peak + " pending";
  const ceiling = Math.max(4, Math.ceil(peak / 4) * 4);
  ctx.font = "12px system-ui";
  for (let i = 0; i <= 4; i++) {
    const y = 14 + (i * (h - 30)) / 4;
    ctx.fillStyle = "#526b78";
    ctx.fillText(String((ceiling * (4 - i)) / 4), 0, y + 4);
    ctx.fillStyle = "#e4eaef";
    ctx.fillRect(44, y, w - 50, 1);
  }
  ctx.beginPath();
  values.forEach((v, i) => {
    const x = 44 + ((n - values.length + i) * (w - 50)) / (n - 1);
    const y = h - 16 - (v * (h - 30)) / ceiling;
    ctx.lineTo(x, y);
    if (i === values.length - 1) {
      ctx.fillStyle = "#008976";
      ctx.fillRect(x - 3, y - 3, 6, 6);
    }
  });
  ctx.strokeStyle = "#008976";
  ctx.lineWidth = 2.5;
  ctx.stroke();
}
async function poll() {
  if (paused || busy) return;
  busy = true;
  try {
    const response = await fetch("./status");
    if (!response.ok) throw Error("Unavailable");
    const data = await response.json();
    if (paused) return;
    for (const field of ["pending", "rejected", "conflicts", "cursor", "state"])
      el(field).textContent = data.status[field];
    el("state").dataset.state = data.status.state;
    el("notice").hidden = !data.status.error;
    el("notice").textContent = data.status.error ?? "";
    historyPoints.push(data.status.pending);
    if (historyPoints.length > 600) historyPoints.shift();
    queue = data.queue;
    el("updated").textContent = "Updated " + new Date().toLocaleTimeString();
    renderQueue();
    graph();
  } catch {
    el("notice").hidden = false;
    el("notice").textContent =
      "Client unavailable. Displaying the last sample.";
  } finally {
    busy = false;
  }
}
el("pause").onclick = () => {
  paused = !paused;
  el("pause").textContent = paused ? "Resume updates" : "Pause updates";
  if (!paused) poll();
};
el("filter").oninput = renderQueue;
el("window").onchange = graph;
window.addEventListener("resize", graph);
poll();
setInterval(poll, 1000);
