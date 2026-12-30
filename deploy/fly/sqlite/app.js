"use strict";
const $ = id => document.getElementById(id);
const paths = {
  help: '<circle cx="12" cy="12" r="9"/><path d="M9 9a3 3 0 1 1 4 3c-1 .5-1 1-1 2m0 3v.1"/>',
  plus: '<path d="M12 4v16M4 12h16"/>',
  play: '<path d="M6 4l13 8-13 8z" fill="currentColor"/>',
  stop: '<rect x="5" y="5" width="14" height="14" rx="2" fill="currentColor"/>',
  power: '<path d="M12 2v9M6.6 5.6a9 9 0 1 0 10.8 0"/>',
  database: '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14a8 3 0 0 0 16 0V5M4 12a8 3 0 0 0 16 0"/>',
  arrow: '<path d="M3 12h17m-6-6 6 6-6 6"/>',
  disk: '<rect x="2" y="12" width="20" height="8" rx="2"/><path d="m2 14 4-10h12l4 10M6 16h1m3 0h1"/>',
  bucket: '<ellipse cx="12" cy="5.5" rx="9" ry="3.5"/><path d="M3 6l2 13a10 4 0 0 0 14 0l2-13M4 11a8 8 0 0 0 16 0"/>',
  edit: '<path d="M4 16 16 4q2-2 4 0t0 4L8 20l-5 1zM14 6l4 4"/>'
};
function icon(name) {
  return '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">' + paths[name] + '</svg>';
}
document.querySelectorAll("i[data-icon]").forEach(el => el.innerHTML = icon(el.dataset.icon));
document.querySelectorAll("[data-close]").forEach(el => el.onclick = () => el.closest("dialog").close());
$("guide").onclick = () => $("about").showModal();

let state, edit, victim, lastKey, pending, toastTimer, busy = false, timer, running = 0;
let demoKey = sessionStorage.getItem("demoKey") || "";
const clock = ms => new Date(ms).toLocaleTimeString([], {hour12:false});
const nodeName = id => "Node " + id;
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
const online = () => state?.nodes.filter(n => n.boot) || [];
function toast(text) {
  clearTimeout(toastTimer);
  $("toast").textContent = text;
  $("toast").hidden = false;
  toastTimer = setTimeout(() => $("toast").hidden = true, 4100);
}

async function api(path, data) {
  const headers = {"X-SQLite-Demo":"1"};
  if (demoKey) headers.Authorization = "Bearer " + demoKey;
  const options = {headers, signal: AbortSignal.timeout(12500)};
  if (data) {
    headers["Content-Type"] = "application/json";
    options.method = "POST";
    options.body = JSON.stringify(data);
  }
  const response = await fetch("/api/" + path, options);
  if (response.status === 401) {
    sessionStorage.removeItem("demoKey");
    if (!$("access").open) $("access").showModal();
    $("keyerror").textContent = demoKey ? "Check the key and try again." : "";
    throw new Error($("keyerror").textContent || "Demo key required.");
  }
  if (!response.headers.get("content-type")?.includes("application/json")) throw new Error("Gateway unavailable.");
  const result = await response.json();
  if (!response.ok) throw Object.assign(new Error(result.error), {status:response.status});
  return result;
}
$("access").oncancel = e => e.preventDefault();
$("unlock").onsubmit = async e => {
  e.preventDefault();
  demoKey = $("key").value.trim();
  try {
    const next = await api("state");
    sessionStorage.setItem("demoKey", demoKey);
    $("access").close();
    $("key").value = "";
    draw(next);
    refresh();
  } catch (error) { $("keyerror").textContent = error.message; }
};

const rack = '<svg viewBox="0 0 44 44" class="rack" aria-hidden="true">' +
  [19,10,1].map(y => '<g transform="translate(0 '+ y +')"><path d="M2 11l20-9 20 9v6l-20 9-20-9z" fill="currentColor" stroke="white" stroke-width="1.4"/><path d="m3 11 19-8.4L41 11l-19 8.5z" fill="white" opacity=".35"/><path d="m22 19.5 19-8.5v5l-19 8.5z" fill="black" opacity=".18"/><path d="m7 15 3 1.4" stroke="white" stroke-width="1.6" stroke-linecap="round"/></g>').join("")+'</svg>';
for (let id=1; id<=3; id++) {
  const card = document.createElement("article");
  card.className = "voter n" + id;
  card.id = "voter" + id;
  card.innerHTML = '<div class="top">'+rack+'<div><h3>'+nodeName(id)+'</h3><span class="boot"></span></div><span class="grow"></span><span class="badge">Starting</span></div>' +
    '<div class="stats"><div><small>Writes</small><b>-</b></div><div><small>Raft index</small><b>-</b></div><div><small>Checksum</small><b>-</b></div></div>' +
    '<div class="bottom"><small>Waiting for quorum</small><button disabled class="quiet" aria-label="Kill node '+id+'"><i>'+icon("power")+'</i>Kill node</button></div>';
  card.querySelector("button").onclick = () => {
    victim = state.nodes[id-1];
    $("killtitle").textContent = "Kill node " + id + "?";
    $("kill").showModal();
  };
  $("nodes").append(card);
}
function card(n) {
  const root = $("voter"+n.id);
  root.classList.toggle("down", !!n.offline);
  const badge = root.querySelector(".badge");
  badge.className = "badge "+(n.offline ? "bad" : n.synced ? "good" : "wait");
  badge.textContent = n.offline ? "Offline" : n.synced ? "Online" : "Syncing";
  root.querySelector(".boot").textContent = n.boot ? "boot "+n.boot.slice(0,6) : "unreachable";
  const stats = root.querySelectorAll(".stats b");
  stats[0].textContent = n.writes ?? "-";
  stats[1].textContent = n.log ?? "-";
  stats[2].textContent = n.digest?.slice(0,8) ?? "-";
  stats[2].title = n.digest || "";
  root.querySelector(".bottom small").textContent = n.offline ? "Waiting for node" : "Change #" + n.seq;
  const btn = root.querySelector("button");
  btn.disabled = !state.canKill;
  btn.title = state.cooldown ? "Cooldown ends in "+Math.ceil(state.cooldown/1000)+"s" :
    state.canKill ? "Stop this writer and Raft voter" : "Wait for all three voters to agree";
}

function drawRows() {
  // Only numeric, server-generated fields go into templates. Record values
  // use textContent even when copied into the activity feed.
  const rows = state.records.map(record => {
    const row = document.createElement("tr");
    row.innerHTML = '<td class="id">#'+record.id+'</td><td></td><td><span class="who n'+record.writer+'">'+nodeName(record.writer)+'</span></td><td class="rev">v'+record.version+'</td><td><button class="quiet" aria-label="Edit record '+record.id+'"><i>'+icon("edit")+'</i></button></td>';
    row.cells[1].textContent = record.body;
    row.querySelector("button").onclick = () => openWriter(record);
    return row;
  });
  $("rows").replaceChildren(...rows);
  $("total").textContent = state.count;
  $("range").textContent = "Showing "+rows.length+" of "+state.count+" records · "+state.seq+" changes";
  const events = state.events.map(event => {
    const li = document.createElement("li");
    li.innerHTML = '<span class="chip n'+event.writer+'">N'+event.writer+'</span><div><strong>'+
      (event.version === 1 ? "Added" : "Edited")+' record #'+event.record+
      '</strong><p></p></div><time>'+clock(event.at)+'</time>';
    li.querySelector("p").textContent = event.body;
    return li;
  });
  $("events").replaceChildren(...events);
}
function notice(text, type="") {
  $("notice").hidden = !text;
  $("notice").className = type;
  $("notice").textContent = text;
}
function draw(next) {
  state = next;
  const count = online().length;
  const synced = state.nodes.every(n => n.synced);
  $("location").textContent = state.local ? "Single host  /  three processes" : "Fly.io  /  "+state.region+"  /  three machines";
  $("summary").textContent = count+" of 3 nodes available. "+(count < 2 ? "Waiting for a majority to resume writes." :
    count === 2 ? "The two remaining voters can still commit." : "Run traffic, then kill a node to watch it recover.");
  $("disk").textContent = state.local ? "3 disk directories" : "3 local NVMe volumes";
  $("archive").textContent = state.local ? "RustFS" : "Tigris";
  $("bucket").textContent = state.bucket;
  $("sync").textContent = synced ? "✓ All replicas agree" : count < 3 ? "Waiting for voters" : "Comparing replicas";
  $("sync").className = synced ? "" : "pending";
  $("aboutEnv").textContent = state.local ? "This preview uses three processes on one host, with separate directories and a local RustFS bucket." :
    "Each voter runs on a separate Fly Machine with a local volume. Tigris stores the archived appends.";
  $("build").textContent = "Build "+state.version.slice(0,12);
  $("add").disabled = count < 2;
  $("traffic").disabled = !running && count < 2;
  $("live").textContent = count >= 2 ? "Live" : "Waiting";
  $("live").className = "badge " + (count >= 2 ? "good" : "wait");
  state.nodes.forEach(card);
  const crash = state.incident;
  if (crash && state.at-crash.at < 90000) {
    const n = state.nodes[crash.target-1];
    const cooldown = state.cooldown ? " Next kill in "+Math.ceil(state.cooldown/1000)+"s." : "";
    if (!n.boot || n.boot === crash.boot) {
      notice(nodeName(n.id)+" restarting. "+(state.seq-crash.seq)+" changes since the kill request. "+(count>=2?"Writes can continue.":"Waiting for quorum."));
    } else if (!synced) {
      notice(nodeName(n.id)+" is back. Comparing the local logs and database checksums.");
    } else {
      notice(nodeName(n.id)+" recovered in "+((n.ready-crash.at)/1000).toFixed(1)+"s. All replicas agree at change #"+state.seq+"."+cooldown, "ok");
    }
  } else notice(count < 2 ? "No quorum. Writes are paused until at least two voters are reachable." : "", "err");
  const viewKey = state.seq + "/" + state.count;
  if (lastKey !== viewKey) {
    drawRows();
    lastKey = viewKey;
  }
}

async function refresh() {
  clearTimeout(timer);
  if (busy || $("access").open) return;
  busy = true;
  try {
    draw(await api("state"));
  } catch (error) {
    notice(error.message+" Retrying…","err");
    $("add").disabled = true;
    $("traffic").disabled = !running;
    $("live").textContent = "Disconnected";
    $("live").className = "badge bad";
    document.querySelectorAll(".voter button").forEach(b => b.disabled = true);
  } finally {
    busy = false;
    timer = setTimeout(refresh, document.hidden ? 8000 : 1150);
  }
}
document.addEventListener("visibilitychange", () => {if (!document.hidden) refresh();});

function openWriter(item=null) {
  edit = item;
  pending = null;
  $("formtitle").textContent = edit ? "Edit record #"+edit.id+" · v"+edit.version : "Add record";
  $("body").value = edit?.body ?? "";
  $("formerror").textContent = "";
  $("node").replaceChildren(...online().map(n => new Option(nodeName(n.id), n.id)));
  const other = online().find(n => n.id !== edit?.writer);
  if (other) $("node").value = other.id;
  $("write").showModal();
}
$("add").onclick = () => openWriter();
function requestId() {
  return crypto.randomUUID().replaceAll("-", "");
}
$("writer").onsubmit = async e => {
  e.preventDefault();
  const body = $("body").value.trim();
  if (!body) { $("formerror").textContent = "Enter a value."; return; }
  if (!pending || pending.body !== body) {
    pending = {body, request:requestId(), record:edit?.id, version:edit?.version};
  }
  $("save").disabled = true;
  try {
    const result = await api("write",{...pending, node:Number($("node").value)});
    $("write").close();
    toast(nodeName(result.writer)+" saved record #"+result.record+" · v"+result.version);
    refresh();
  } catch (error) {
    $("formerror").textContent = error.message + (error.status < 500 ? "" : " Retry the same value safely on another node.");
  } finally { $("save").disabled = false; }
};
$("confirm").onclick = async () => {
  $("kill").close();
  document.querySelectorAll(".voter button").forEach(b => b.disabled = true);
  try {
    await api("kill", {node:victim.id, boot:victim.boot});
    toast("Kill requested for node "+victim.id);
  } catch (error) { toast(error.message); }
  refresh();
};

const samples = ["Cache check", "Queue depth", "Read latency", "Archive check", "Follower sync"];
function toggleTraffic(flag) {
  $("traffic").classList.toggle("running", flag);
  $("traffic").querySelector("i").innerHTML = icon(flag ? "stop" : "play");
  $("traffic").querySelector("span").textContent = flag ? "Stop traffic" : "Run traffic";
}
$("traffic").onclick = async () => {
  if (running) {
    running = 0;
    toggleTraffic(false);
    return;
  }
  const session = running = Date.now();
  toggleTraffic(true);
  let current, cursor = 0, count = 0;
  // Only edit records created by this run. A user's competing edit wins.
  while (running === session && count < 30) {
    const voters = online();
    if (voters.length < 2 || document.hidden) break;
    if (count % 3 === 0) current = undefined;
    const name = samples[Math.floor(count/3) % samples.length];
    const change = {request:requestId(), record:current?.record, version:current?.version,
      body:name+" · "+["queued","running","complete"][count % 3]};
    let committed = false;
    for (let attempt=0; attempt<3 && running === session; attempt++) {
      const node = voters[cursor++ % voters.length].id;
      try {
        current = await api("write", {...change,node});
        committed = true;
        break;
      } catch (error) {
        if (error.status === 409) break;
        await delay(200);
      }
    }
    if (!committed) break;
    count++;
    if (running !== session) return;
    $("traffic").querySelector("span").textContent = "Stop · "+count+"/30";
    refresh();
    await delay(1000);
  }
  if (running === session) {
    running = 0;
    toggleTraffic(false);
    toast("Traffic stopped after "+count+" confirmed changes.");
  }
};
refresh();
