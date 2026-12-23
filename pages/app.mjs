import { defaults, scenarios, simulate } from "./simulation.mjs";
import {
  capabilities, cloudflareCases, findings, gatewayPolicies, protocolScenarios, storageModes, ttfbRows,
} from "./content.mjs";

const $ = (id) => document.getElementById(id);

// Build DOM nodes without innerHTML so playground input is always treated as text.
function h(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value === undefined || value === null || value === false) continue;
    if (key.startsWith("on")) node.addEventListener(key.slice(2).toLowerCase(), value);
    else if (key === "class") node.className = value;
    else if (key === "style") Object.assign(node.style, value);
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const child of children.flat()) {
    if (child === undefined || child === null || child === false) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

function tabs(container, items, current, pick) {
  container.replaceChildren(...items.map(([id, label]) => h("button", {
    type: "button", class: "tab", "aria-pressed": String(id === current), onClick: () => pick(id),
  }, label)));
}

/* 01 Capability map */
let currentCap = "append";
const capDetail = $("cap-detail");

function renderCaps() {
  $("caps").replaceChildren(...capabilities.map((cap) => h("button", {
    type: "button", class: cap.id === "specs" ? "cap-btn spec" : "cap-btn",
    "aria-pressed": String(cap.id === currentCap), onClick: () => selectCap(cap.id),
  }, h("span", { class: "tag" }, cap.tag), h("span", { class: "title" }, cap.title))));

  const cap = capabilities.find((c) => c.id === currentCap);
  const svg = (path) => {
    const s = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    s.setAttribute("viewBox", "0 0 24 24");
    s.setAttribute("aria-hidden", "true");
    const p = document.createElementNS("http://www.w3.org/2000/svg", "path");
    p.setAttribute("d", path);
    s.append(p);
    return s;
  };
  capDetail.replaceChildren(
    h("div", { class: "cap-main" },
      h("p", { class: "tag accent" }, cap.tag),
      h("h3", {}, cap.title),
      h("p", { class: "summary" }, cap.summary),
      h("ul", { class: "checks" }, cap.points.map((p) => h("li", {}, svg("M5 12l5 5L19 7"), h("span", {}, p))))),
    h("div", { class: "cap-side" },
      h("div", { class: "metric" }, h("strong", {}, cap.metric), h("span", {}, cap.metricLabel)),
      h("div", {}, h("p", { class: "meta caps" }, "Try it"), h("pre", { class: "code" }, cap.cmd)),
      h("a", { href: cap.doc }, "Read the source docs")),
  );
}

function selectCap(id) {
  currentCap = id;
  renderCaps();
}

for (const block of document.querySelectorAll("[data-cap]")) {
  block.addEventListener("click", () => {
    selectCap(block.dataset.cap);
    $("map").scrollIntoView({ behavior: "smooth", block: "start" });
  });
}

/* 02 Protocol walkthrough */
const lanes = [["Client", "SDK / curl / app"], ["Proxy", "append-core planner"], ["Manifest", "one mutable object, ETag CAS"], ["Segments", "immutable payloads"]];
let scenId = "new";
let step = 0;

function renderProtocol() {
  const scen = protocolScenarios.find((s) => s.id === scenId);
  const cur = scen.steps[step];
  tabs($("scen-tabs"), protocolScenarios.map((s) => [s.id, s.label]), scenId, (id) => { scenId = id; step = 0; renderProtocol(); });
  $("lanes").replaceChildren(...lanes.map(([name, sub]) => h("div", {
    class: "lane", "data-on": String(cur.on.includes(name)),
  }, h("strong", {}, name), h("span", {}, sub))));
  $("steps").replaceChildren(...scen.steps.map((s, i) => h("li", {}, h("button", {
    type: "button", class: "step-btn", "data-state": i === step ? "current" : i < step ? "done" : "todo",
    "aria-current": i === step ? "step" : null, onClick: () => { step = i; renderProtocol(); },
  }, h("span", { class: "n" }, String(i + 1).padStart(2, "0")), h("span", {}, s.title)))));
  $("step-count").textContent = `Step ${step + 1} of ${scen.steps.length}`;
  $("step-title").textContent = cur.title;
  $("step-body").textContent = cur.body;
  $("step-wire").textContent = cur.wire;
  $("scen-outcome").textContent = scen.outcome;
  $("prev-step").disabled = step === 0;
  $("next-step").disabled = step === scen.steps.length - 1;
}
$("prev-step").addEventListener("click", () => { step = Math.max(0, step - 1); renderProtocol(); });
$("next-step").addEventListener("click", () => {
  const count = protocolScenarios.find((s) => s.id === scenId).steps.length;
  step = Math.min(count - 1, step + 1);
  renderProtocol();
});

/* 03 Append playground */
const encoder = new TextEncoder();
const pg = { entries: [], resp: null, lastReq: null, nextId: 2, offMode: "current" };
const byteLen = (s) => encoder.encode(s).length;
const totalLen = () => pg.entries.reduce((sum, e) => sum + e.length, 0);

function fakeDigest(str) {
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193 ^ str.length;
  for (let i = 0; i < str.length; i++) {
    const c = str.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 16777619) >>> 0;
    h2 = Math.imul(h2 ^ c, 2246822519) >>> 0;
  }
  return h1.toString(16).padStart(8, "0") + h2.toString(16).padStart(8, "0").slice(-4);
}

function offsetFor(mode) {
  const len = totalLen();
  if (mode === "none") return null;
  if (mode === "current") return len;
  if (pg.entries.length === 0) return 1;
  return len - pg.entries[pg.entries.length - 1].length;
}

const receipt = (e) => JSON.stringify({ offset: e.offset, length: e.length, generation: e.gen, total_length: e.offset + e.length });

function send(req, isRetry) {
  const len = totalLen();
  const bytes = byteLen(req.body);
  let advanceKey = false;
  if (bytes === 0) {
    pg.resp = { code: "400", tone: "bad", title: "Bad Request", msg: "Zero-byte appends are rejected before any storage I/O." };
  } else if (!/^[\x21-\x7e]{1,128}$/.test(req.key)) {
    pg.resp = { code: "400", tone: "bad", title: "Bad Request", msg: "Idempotency-Key must be 1 to 128 visible ASCII bytes." };
  } else {
    const prior = pg.entries.find((e) => e.key === req.key);
    if (prior && prior.body === req.body && prior.intent === req.offset) {
      pg.resp = { code: "200", tone: "replay", title: "OK, original receipt replayed", receipt: receipt(prior),
        msg: `Key ${req.key} already committed at offset ${prior.offset} in generation ${prior.gen}. The receipt is resolved before any offset or capacity check, so nothing is written twice. Cost: one manifest GET.` };
      advanceKey = true;
    } else if (prior) {
      pg.resp = { code: "409", tone: "warn", title: "Conflict: key reused for a different intent",
        msg: `Key ${req.key} was first used with a different body or Append-Offset. Reusing an ID for a new intent is rejected; pick a fresh key.` };
    } else if (req.offset !== null && req.offset !== len) {
      pg.resp = { code: "409", tone: "warn", title: "Conflict: offset mismatch",
        msg: `Append-Offset ${req.offset} does not match the current length ${len}. Another writer committed first. Re-read the object and decide what to append.` };
    } else {
      const entry = { key: req.key, body: req.body, offset: len, length: bytes, gen: pg.entries.length + 1, intent: req.offset, sha: fakeDigest(req.body) };
      pg.entries.push(entry);
      if (req.lose && !isRetry) {
        pg.resp = { code: "???", tone: "lost", title: "Reply lost, outcome unknown",
          msg: "The conditional manifest PUT succeeded (see the manifest), but the response never reached the client. Press Retry last request: identical key, body and offset intent resolve to the original receipt with 200." };
      } else {
        pg.resp = { code: "201", tone: "ok", title: "Created", receipt: receipt(entry),
          msg: `Committed ${bytes} bytes at offset ${len}. Manifest moved to generation ${entry.gen}.` };
        advanceKey = true;
      }
    }
  }
  pg.lastReq = req;
  if (advanceKey) $("pg-key").value = `record-${pg.nextId++}`;
  renderPlayground();
}

function renderPlayground() {
  const body = $("pg-body").value;
  const key = $("pg-key").value;
  const offset = offsetFor(pg.offMode);
  tabs($("pg-off"), [["none", "None (blind)"], ["current", "Current tail"], ["stale", "Stale"]], pg.offMode, (id) => { pg.offMode = id; renderPlayground(); });
  $("pg-request").textContent = `POST /v1/objects/logs/example HTTP/1.1\nIdempotency-Key: ${key}${offset === null ? "" : `\nAppend-Offset: ${offset}`}\nContent-Length: ${byteLen(body)}\n\n${body}`;
  $("pg-retry").disabled = !pg.lastReq;

  const resp = pg.resp;
  $("pg-resp").replaceChildren(...(resp ? [
    h("div", { class: "row" }, h("span", { class: `badge ${resp.tone}` }, resp.code), h("strong", { class: "resp-title" }, resp.title)),
    h("p", {}, resp.msg),
    resp.receipt ? h("pre", { class: "receipt" }, resp.receipt) : null,
  ] : [h("p", { class: "note" }, "No requests yet. Send ", h("code", {}, "hello "), " at offset 0, then change the body to ", h("code", {}, "world"), " and send again.")]));

  $("pg-len").textContent = `length ${totalLen()} · generation ${pg.entries.length}`;
  $("pg-bytes").replaceChildren(...(pg.entries.length ? pg.entries.map((e, i) => h("div", { class: `chip c${i % 4}` },
    h("small", {}, `@${e.offset}`), h("span", {}, e.body))) : [h("span", { class: "empty" }, "404 - object has no committed appends")]));
  $("pg-manifest").replaceChildren(...pg.entries.map((e) => h("tr", {},
    h("td", {}, e.gen), h("td", {}, e.offset), h("td", {}, e.length), h("td", {}, e.key),
    h("td", {}, e.intent === null ? "blind" : `@${e.intent}`), h("td", {}, `seg/${e.sha}`))));
}

$("pg-form").addEventListener("submit", (event) => {
  event.preventDefault();
  send({ key: $("pg-key").value, body: $("pg-body").value, offset: offsetFor(pg.offMode), lose: $("pg-lose").checked }, false);
});
$("pg-retry").addEventListener("click", () => { if (pg.lastReq) send(pg.lastReq, true); });
$("pg-reset").addEventListener("click", () => {
  Object.assign(pg, { entries: [], resp: null, lastReq: null, nextId: 2 });
  $("pg-key").value = "record-1";
  $("pg-body").value = "hello ";
  renderPlayground();
});
$("pg-body").addEventListener("input", renderPlayground);
$("pg-key").addEventListener("input", renderPlayground);

/* 04 Durability modes */
let modeId = "ssd";
function renderModes() {
  const mode = storageModes.find((m) => m.id === modeId);
  tabs($("mode-tabs"), storageModes.map((m) => [m.id, m.label]), modeId, (id) => { modeId = id; renderModes(); });
  const chain = [];
  mode.chain.forEach((label, i) => {
    const kind = i === mode.hot ? "ack" : label.includes("S3") ? "s3" : "";
    chain.push(h("div", { class: `hop ${kind}` }, i === mode.hot ? `${label}  (ack)` : label));
    if (i < mode.chain.length - 1) chain.push(h("span", { class: "arrow", "aria-hidden": "true" }, "→"));
  });
  $("mode-chain").replaceChildren(...chain);
  $("mode-facts").replaceChildren(...[["Flags", mode.flags, "mono"], ["Acknowledged when", mode.ack, "strong"], ["After a crash", mode.recovery, ""], ["Use it for", mode.use, ""]]
    .map(([dt, dd, cls]) => h("div", {}, h("dt", {}, dt), h("dd", { class: cls }, dd))));
}

/* 05 Gateway policies */
let gwId = "writeback";
function renderGateway() {
  const gw = gatewayPolicies.find((g) => g.id === gwId);
  tabs($("gw-tabs"), gatewayPolicies.map((g) => [g.id, g.label]), gwId, (id) => { gwId = id; renderGateway(); });
  $("gw-steps").replaceChildren(...gw.steps.map((s) => h("li", {}, s)));
  $("gw-headers").textContent = gw.headers;
  $("gw-note").textContent = gw.note;
}

let size = 4;
function renderTtfb() {
  tabs($("size-tabs"), [[4, "4 KiB"], [64, "64 KiB"]], size, (id) => { size = id; renderTtfb(); });
  $("ttfb").replaceChildren(...ttfbRows.map(([label, a50, a95, b50, b95, local]) => {
    const p50 = size === 4 ? a50 : b50;
    const p95 = size === 4 ? a95 : b95;
    return h("div", { class: "bar-row" },
      h("span", { class: "bar-label" }, label),
      h("span", { class: "bar-track" }, h("span", { class: `bar ${local ? "s3" : "grey"}`, style: { width: `${(p50 / 280 * 100).toFixed(1)}%` } })),
      h("span", { class: "bar-value" }, `${p50} ms `, h("small", {}, `/ ${p95}`)));
  }));
}

/* Request simulator (model in simulation.mjs) */
const scenarioSelect = $("scenario");
for (const [id, { label }] of Object.entries(scenarios)) scenarioSelect.add(new Option(label, id));
const simMode = $("mode");
const writeMode = $("write-mode");
const ttl = $("ttl");
const rtt = $("rtt");
const capacity = $("capacity");
simMode.value = defaults.mode;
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

function renderSimulator() {
  const settings = {
    mode: simMode.value,
    writeMode: writeMode.value,
    ttlMs: Number(ttl.value),
    originMs: Number(rtt.value),
    capacityMiB: Number(capacity.value),
  };
  ttl.disabled = settings.mode === "validate";
  set("ttl-value", ttl.disabled ? "Off" : milliseconds(settings.ttlMs));
  set("rtt-value", milliseconds(settings.originMs));
  set("capacity-value", `${settings.capacityMiB} MiB`);
  set("scenario-note", scenarios[scenarioSelect.value].description);
  const { rows, stats } = simulate(scenarioSelect.value, settings);
  const baseline = settings.mode === "validate" ? stats
    : simulate(scenarioSelect.value, { ...settings, mode: "validate" }).stats;
  set("calls", stats.calls);
  set("bytes", payload(stats.bytes));
  set("local", stats.local);
  set("median", milliseconds(stats.median));
  set("calls-baseline", `Live validation · ${baseline.calls} calls`);
  set("bytes-baseline", `Live validation · ${payload(baseline.bytes)}`);
  set("median-baseline", `Live validation · ${milliseconds(baseline.median)}`);
  document.querySelector(".writeback-legend").hidden = settings.writeMode !== "writeback";

  const end = Math.max(...rows.map((row) => Math.max(row.end, row.archivedAt ?? 0))) * 1.015;
  $("timeline").replaceChildren(...rows.map((row) => {
    const target = row.range ? `${row.target} · bytes=0–${row.range[1] - 1}` : row.target;
    let revision = row.revision && row.status ? `HTTP ${row.status} · ${row.revision}`
      : row.status ? `HTTP ${row.status}` : `S3 commits ${row.revision}`;
    if (row.archivedAt !== undefined) revision += ` · S3 at +${milliseconds(row.archivedAt)}`;
    const track = h("div", { class: "track", "aria-hidden": "true" });
    if (row.uploadAt !== undefined) {
      track.append(h("span", { class: "trace-bar background-upload", style: {
        left: `${row.uploadAt / end * 100}%`, width: `${(row.archivedAt - row.uploadAt) / end * 100}%`,
      } }));
    }
    track.append(h("span", { class: "trace-bar", style: { left: `${row.at / end * 100}%`, width: `${(row.end - row.at) / end * 100}%` } }));
    return h("tr", { class: row.route },
      h("td", {}, h("span", { class: "verb" }, row.method), h("code", {}, target), h("small", { class: "request-time" }, `+${milliseconds(row.at)}`)),
      h("td", {}, h("span", { class: "route-name" }, routes[row.route]), h("small", { class: "revision" }, revision)),
      h("td", { class: "track-cell" }, track),
      h("td", { class: "duration" }, row.route === "direct" ? "—" : milliseconds(row.end - row.at)));
  }));
}
document.querySelector(".controls").addEventListener("input", renderSimulator);

/* 06 Measured results */
let perf = "wal";
let cfCase = 0;
function renderPerf() {
  tabs($("perf-tabs"), [["wal", "S2 Lite"], ["snapshots", "S3 metadata"], ["cf", "Cloudflare: append vs PUT"], ["redis", "Redis"], ["kafka", "Kafka"]], perf, (id) => { perf = id; renderPerf(); });
  for (const panel of document.querySelectorAll("[data-perf]")) panel.hidden = panel.dataset.perf !== perf;
  tabs($("cf-tabs"), cloudflareCases.map((c, i) => [i, c[0]]), cfCase, (i) => { cfCase = i; renderPerf(); });
  const [, append, oneShot, rewrite] = cloudflareCases[cfCase];
  $("cf-bars").replaceChildren(...[["Append", append, "accent"], ["One-shot PUT", oneShot, "grey"], ["Rewrite PUT", rewrite, "dark"]]
    .map(([label, [p50, p95], tone]) => h("div", { class: "bar-row" },
      h("span", { class: "bar-label strong" }, label),
      h("span", { class: "bar-track" }, h("span", { class: `bar ${tone}`, style: { width: `${(p50 / 500 * 100).toFixed(1)}%` } })),
      h("span", { class: "bar-value" }, `${p50} ms `, h("small", {}, `p95 ${p95.toLocaleString("en-US")}`)))));
}

/* 07 Verification findings */
let openFinding = 1;
function renderFindings() {
  $("findings").replaceChildren(...findings.map(([kind, title, layer, body], i) => {
    const open = openFinding === i;
    return h("div", { class: "fold" },
      h("button", { type: "button", "aria-expanded": String(open), onClick: () => { openFinding = open ? -1 : i; renderFindings(); } },
        h("span", { class: kind === "Real bug" ? "kind real" : "kind" }, kind),
        h("span", { class: "fold-title" }, title),
        h("span", { class: "fold-layer" }, layer),
        h("span", { class: "chev", "aria-hidden": "true" }, "▾")),
      open ? h("p", {}, body) : null);
  }));
}

renderCaps();
renderProtocol();
renderPlayground();
renderModes();
renderGateway();
renderTtfb();
renderSimulator();
renderPerf();
renderFindings();
