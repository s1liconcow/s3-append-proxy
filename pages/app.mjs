import { defaults, scenarios, simulate } from "./simulation.mjs";

const $ = (id) => document.getElementById(id);
const scenario = $("scenario");
for (const [id, { label }] of Object.entries(scenarios)) {
  scenario.add(new Option(label, id));
}
const mode = $("mode");
const writeMode = $("write-mode");
const ttl = $("ttl");
const rtt = $("rtt");
const capacity = $("capacity");
mode.value = defaults.mode;
writeMode.value = defaults.writeMode;
ttl.value = defaults.ttlMs;
rtt.value = defaults.originMs;
capacity.value = defaults.capacityMiB;

const routes = {
  origin: "S3 response",
  validated: "Validated bytes",
  local: "Local reply",
  write: "S3 acknowledgment",
  direct: "Outside gateway",
  "staged-write": "SSD acknowledgment",
  "staged-read": "Pending SSD data",
  retry: "Retry after drain",
};
const milliseconds = (number) => `${Math.round(number)} ms`;
const payload = (bytes) => {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / 1024 / 1024).toFixed(2)} MiB`;
};
const set = (id, content) => { $(id).textContent = content; };

function render() {
  const settings = {
    mode: mode.value,
    writeMode: writeMode.value,
    ttlMs: Number(ttl.value),
    originMs: Number(rtt.value),
    capacityMiB: Number(capacity.value),
  };
  ttl.disabled = settings.mode === "validate";
  set("ttl-value", ttl.disabled ? "Off" : milliseconds(settings.ttlMs));
  set("rtt-value", milliseconds(settings.originMs));
  set("capacity-value", `${settings.capacityMiB} MiB`);
  set("scenario-note", scenarios[scenario.value].description);
  const { rows, stats } = simulate(scenario.value, settings);
  const baseline = settings.mode === "validate" ? stats
    : simulate(scenario.value, { ...settings, mode: "validate" }).stats;
  set("calls", stats.calls);
  set("bytes", payload(stats.bytes));
  set("local", stats.local);
  set("median", milliseconds(stats.median));
  set("calls-baseline", `Live validation · ${baseline.calls} calls`);
  set("bytes-baseline", `Live validation · ${payload(baseline.bytes)}`);
  set("median-baseline", `Live validation · ${milliseconds(baseline.median)}`);
  document.querySelector(".writeback-legend").hidden = settings.writeMode !== "writeback";

  const end = Math.max(...rows.map((row) => Math.max(row.end, row.archivedAt ?? 0))) * 1.015;
  const timeline = $("timeline");
  timeline.replaceChildren(...rows.map((row) => {
    const tr = document.createElement("tr");
    tr.className = row.route;
    const request = tr.insertCell();
    const verb = document.createElement("span");
    verb.className = "verb";
    verb.textContent = row.method;
    const target = document.createElement("code");
    target.textContent = row.range ? `${row.target} · bytes=0–${row.range[1] - 1}` : row.target;
    const start = document.createElement("small");
    start.className = "request-time";
    start.textContent = `+${milliseconds(row.at)}`;
    request.append(verb, target, start);
    const result = tr.insertCell();
    const route = document.createElement("span");
    route.className = "route-name";
    route.textContent = routes[row.route];
    const revision = document.createElement("small");
    revision.className = "revision";
    revision.textContent = row.revision && row.status ? `HTTP ${row.status} · ${row.revision}`
      : row.status ? `HTTP ${row.status}` : `S3 commits ${row.revision}`;
    if (row.archivedAt !== undefined) {
      revision.textContent += ` · S3 at +${milliseconds(row.archivedAt)}`;
    }
    result.append(route, revision);
    const trackCell = tr.insertCell();
    trackCell.className = "track-cell";
    const track = document.createElement("div");
    track.className = "track";
    track.setAttribute("aria-hidden", "true");
    const bar = document.createElement("span");
    bar.className = "trace-bar";
    bar.style.left = `${row.at / end * 100}%`;
    bar.style.width = `${(row.end - row.at) / end * 100}%`;
    if (row.uploadAt !== undefined) {
      const background = document.createElement("span");
      background.className = "trace-bar background-upload";
      background.style.left = `${row.uploadAt / end * 100}%`;
      background.style.width = `${(row.archivedAt - row.uploadAt) / end * 100}%`;
      track.append(background);
    }
    track.append(bar);
    trackCell.append(track);
    const duration = tr.insertCell();
    duration.className = "duration";
    duration.textContent = row.route === "direct" ? "—" : milliseconds(row.end - row.at);
    return tr;
  }));
}

document.querySelector(".controls").addEventListener("input", render);
render();
