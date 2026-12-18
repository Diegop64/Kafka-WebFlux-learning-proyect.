// Panel Kafka · JavaScript sin dependencias.
// Habla solo con el gateway (este mismo servicio, puerto 8090): /gw/... reenvía a los servicios
// y /api/kafka/... consulta Kafka con la API Admin.
"use strict";

// ───────────── utilidades ─────────────
const $ = (sel) => document.querySelector(sel);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = (n) => (n ?? 0).toLocaleString("es-ES");
const time = (iso) => {
  const d = iso ? new Date(iso) : new Date();
  return isNaN(d) ? "" : d.toLocaleTimeString("es-ES", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
};

async function api(path, options = {}) {
  try {
    const res = await fetch(path, options);
    const text = await res.text();
    let data = text;
    try { data = text ? JSON.parse(text) : null; } catch { /* texto plano (topología) */ }
    return { ok: res.ok, status: res.status, data };
  } catch (e) {
    return { ok: false, status: 0, data: { error: "El panel no responde: " + e.message } };
  }
}

function errorText(r) {
  if (r.status === 0) return r.data.error;
  const d = r.data;
  if (d && typeof d === "object") {
    if (d.service && d.error) return `${d.service} no responde (${d.error}). ¿Está arrancado?`;
    if (d.errors) return d.errors.map((e) => e.defaultMessage || e.message).join("; ");
    if (d.message || d.error) return `${r.status}: ${d.message || d.error}`;
  }
  return `HTTP ${r.status}`;
}

// ───────────── pestañas (rutas con #hash) ─────────────
const tabs = [...document.querySelectorAll(".tabs a")];
let current = null;
function showTab() {
  const name = (location.hash || "#resumen").slice(1);
  const view = document.getElementById("view-" + name) ? name : "resumen";
  current = view;
  tabs.forEach((a) => a.classList.toggle("active", a.dataset.tab === view));
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === "view-" + view));
  refreshCurrent();
}
window.addEventListener("hashchange", showTab);

// ───────────── tema ─────────────
$("#themeBtn").addEventListener("click", () => {
  const root = document.documentElement;
  const dark = root.dataset.theme ? root.dataset.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  root.dataset.theme = dark ? "light" : "dark";
  try { localStorage.setItem("panel.theme", root.dataset.theme); } catch { /* sin almacenamiento */ }
});
try { const t = localStorage.getItem("panel.theme"); if (t) document.documentElement.dataset.theme = t; } catch { /* nada */ }

// ───────────── actividad ─────────────
function feed(list, tag, html, max = 80) {
  const li = document.createElement("li");
  li.innerHTML = `<time>${time()}</time><div><span class="tag ${tag}">${tag === "stock" ? "stock" : tag === "sales" ? "ventas" : tag === "alert" ? "alerta" : "acción"}</span>${html}</div>`;
  list.prepend(li);
  while (list.children.length > max) list.lastChild.remove();
}
const activity = (tag, html) => feed($("#feed"), tag, html);

// ───────────── estado de los servicios ─────────────
async function loadHealth() {
  const r = await api("/gw/health");
  const box = $("#status");
  if (!r.ok) {
    box.innerHTML = `<span class="pill down">panel sin respuesta</span>`;
    return;
  }
  box.innerHTML = Object.entries(r.data).map(([name, s]) =>
    `<span class="pill ${s.up ? "up" : "down"}" title="${esc(s.detail)} · ${s.millis} ms">${esc(name.replace("-service", ""))} <small>${s.up ? s.millis + " ms" : "caído"}</small></span>`
  ).join("");
}

// ───────────── pedidos ─────────────
$("#orderForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const body = JSON.stringify({ productId: $("#productId").value.trim(), quantity: Number($("#quantity").value) });
  const r = await api("/gw/orders", { method: "POST", headers: { "Content-Type": "application/json" }, body });
  const out = $("#orderResult");
  if (r.ok) {
    const a = r.data;
    out.innerHTML = `<span class="ok">Publicado.</span> Pedido <code>${esc(a.order.id.slice(0, 8))}</code> de ${esc(a.order.productId)} → partición <b>${a.partition}</b>, offset <b>${a.offset}</b>.`;
    activity("action", `Pedido ${esc(a.order.quantity)} × ${esc(a.order.productId)} → partición ${a.partition}, offset ${a.offset}`);
  } else {
    out.innerHTML = `<span class="bad">Rechazado.</span> ${esc(errorText(r))}`;
  }
});

$("#loadForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const btn = $("#loadBtn");
  const q = new URLSearchParams({ count: $("#lCount").value, products: $("#lProducts").value, concurrency: $("#lConc").value });
  btn.disabled = true;
  btn.textContent = "Enviando…";
  const r = await api("/gw/orders/random?" + q, { method: "POST" });
  btn.disabled = false;
  btn.textContent = "Lanzar";
  const out = $("#loadResult");
  if (!r.ok) {
    out.innerHTML = `<span class="bad">Error.</span> ${esc(errorText(r))}`;
    $("#loadBars").innerHTML = "";
    return;
  }
  const d = r.data;
  out.innerHTML = `<span class="ok">${fmt(d.sent)} pedidos</span> en ${fmt(d.millis)} ms · <b>${fmt(d.ordersPerSecond)}</b> pedidos/s. Reparto por partición:`;
  bars($("#loadBars"), Object.entries(d.perPartition).map(([p, n]) => ["partición " + p, n]));
  activity("action", `Generador: ${fmt(d.sent)} pedidos a ${fmt(d.ordersPerSecond)}/s (concurrencia ${esc(q.get("concurrency"))})`);
  loadKpis();
});

document.querySelectorAll("[data-lab]").forEach((b) => b.addEventListener("click", async () => {
  const kind = b.dataset.lab;
  b.disabled = true;
  const r = await api("/gw/orders/lab/" + kind, { method: "POST" });
  b.disabled = false;
  const out = $("#labResult");
  const names = { poison: "Mensaje venenoso", invalid: "Error de negocio", flaky: "Fallo temporal", duplicate: "Pedido duplicado" };
  const next = {
    poison: 'Míralo en la pestaña <a href="#dlt">DLT</a> en un par de segundos.',
    invalid: 'Irá a la <a href="#dlt">DLT</a> sin reintentos.',
    flaky: 'Mira los logs de inventory-service: dos fallos y éxito al tercer intento (~1,5 s). Después, <code>sku-flaky</code> aparece en <a href="#inventario">Inventario</a>.',
    duplicate: 'En <a href="#inventario">Inventario</a>, <code>sku-dup</code> solo baja 1 por cada pulsación.',
  };
  out.innerHTML = r.ok
    ? `<span class="ok">${names[kind]} enviado.</span> ${next[kind]}<pre>${r.data == null ? "(sin cuerpo: " + r.status + " Accepted)" : esc(JSON.stringify(r.data, null, 2))}</pre>`
    : `<span class="bad">Error.</span> ${esc(errorText(r))}`;
  if (r.ok) activity("action", `Laboratorio: ${names[kind]}`);
}));

function bars(container, entries) {
  const max = Math.max(1, ...entries.map(([, v]) => v));
  container.innerHTML = entries.length === 0 ? `<p class="empty">Sin datos todavía.</p>` : entries.map(([label, v]) =>
    `<div class="bar"><span>${esc(label)}</span><span class="track"><span class="fill" style="width:${(100 * v / max).toFixed(1)}%"></span></span><span class="v">${fmt(v)}</span></div>`
  ).join("");
}

// ───────────── inventario (SSE) ─────────────
const inventory = new Map();
function renderInventory(changed) {
  const filter = $("#invFilter").value.trim().toLowerCase();
  const rows = [...inventory.values()]
    .filter((i) => !filter || i.productId.toLowerCase().includes(filter))
    .sort((a, b) => a.productId.localeCompare(b.productId, "es", { numeric: true }));
  $("#invBody").innerHTML = rows.length === 0
    ? `<tr><td colspan="4" class="empty">Sin datos todavía. Lanza pedidos desde la pestaña Pedidos.</td></tr>`
    : rows.map((i) => {
      const pct = Math.max(0, Math.min(100, i.stock));
      const cls = [i.stock < 20 ? "low" : "", i.productId === changed ? "flash" : ""].join(" ");
      return `<tr class="${cls}"><td><code>${esc(i.productId)}</code></td><td class="num stock">${fmt(i.stock)}</td>
        <td class="wide"><div class="meter"><span style="width:${pct}%"></span></div></td><td>${time(i.updatedAt)}</td></tr>`;
    }).join("");
  $("#kpiProducts").textContent = fmt(inventory.size);
}
$("#invFilter").addEventListener("input", () => renderInventory());

/** EventSource reconecta solo si se corta. "gateway-error" llega cuando el servicio de origen está caído. */
function stream(url, liveEl, events) {
  const source = new EventSource(url);
  source.onopen = () => { liveEl.textContent = "en vivo"; liveEl.className = "live on"; };
  source.onerror = () => { liveEl.textContent = "reconectando…"; liveEl.className = "live off"; };
  source.addEventListener("gateway-error", (e) => {
    liveEl.textContent = "servicio caído";
    liveEl.className = "live off";
    try { liveEl.title = JSON.parse(e.data).error; } catch { /* nada */ }
  });
  Object.entries(events).forEach(([name, handler]) => source.addEventListener(name, (e) => {
    liveEl.textContent = "en vivo";
    liveEl.className = "live on";
    handler(JSON.parse(e.data));
  }));
}

stream("/gw/inventory/stream", $("#invLive"), {
  stock: (item) => {
    const before = inventory.get(item.productId);
    inventory.set(item.productId, item);
    renderInventory(item.productId);
    if (before && before.stock !== item.stock) {
      activity("stock", `<code>${esc(item.productId)}</code> ${fmt(before.stock)} → <b>${fmt(item.stock)}</b>`);
    }
  },
});

// ───────────── analítica ─────────────
const knownProducts = new Set();
function syncProductSelect(ids) {
  let changed = false;
  ids.forEach((id) => { if (!knownProducts.has(id)) { knownProducts.add(id); changed = true; } });
  if (!changed) return;
  const sel = $("#salesProduct");
  const prev = sel.value;
  sel.innerHTML = [...knownProducts].sort((a, b) => a.localeCompare(b, "es", { numeric: true }))
    .map((id) => `<option${id === prev ? " selected" : ""}>${esc(id)}</option>`).join("");
  if (!prev) loadSales();
}

async function loadRanking() {
  const r = await api("/gw/analytics/units-sold");
  if (!r.ok) {
    $("#rankBars").innerHTML = `<p class="empty">${esc(errorText(r))}</p>`;
    return;
  }
  bars($("#rankBars"), r.data.slice(0, 15).map((u) => [u.productId, u.units]));
  syncProductSelect(r.data.map((u) => u.productId));
}

async function loadSales() {
  const id = $("#salesProduct").value;
  if (!id) return;
  const r = await api(`/gw/analytics/sales/${encodeURIComponent(id)}?minutes=${$("#salesMinutes").value}`);
  const box = $("#salesChart");
  if (!r.ok) { box.innerHTML = `<p class="empty">${esc(errorText(r))}</p>`; return; }
  if (r.data.length === 0) { box.innerHTML = `<p class="empty">Sin ventas de ${esc(id)} en ese periodo.</p>`; return; }
  const max = Math.max(1, ...r.data.map((s) => s.units));
  box.innerHTML = r.data.map((s) =>
    `<div class="col" title="${s.orders} pedidos, ${s.units} unidades"><div class="stick" style="height:${(100 * s.units / max).toFixed(1)}%"><b>${s.units}</b></div><span>${time(s.windowStart).slice(0, 5)}</span></div>`
  ).join("");
}
$("#salesProduct").addEventListener("change", loadSales);
$("#salesMinutes").addEventListener("change", loadSales);

stream("/gw/analytics/sales/stream", $("#salesLive"), {
  sales: (s) => {
    const html = `<code>${esc(s.productId)}</code> ventana ${time(s.windowStart).slice(0, 5)}: <b>${s.units}</b> uds. en ${s.orders} pedidos`;
    feed($("#salesFeed"), "sales", html, 60);
    activity("sales", html);
    syncProductSelect([s.productId]);
  },
});
stream("/gw/analytics/alerts/stream", $("#alertsLive"), {
  "low-stock": (a) => {
    const html = `<code>${esc(a.productId)}</code> con stock <b>${a.stock}</b> (umbral ${a.threshold})`;
    feed($("#alertsFeed"), "alert", html, 60);
    activity("alert", html);
  },
});

// ───────────── Kafka ─────────────
let topicsCache = [];
async function loadTopics() {
  const r = await api("/api/kafka/topics");
  if (!r.ok) {
    $("#topicsBody").innerHTML = `<tr><td colspan="7" class="empty">Kafka no responde. ¿Está arrancado (docker compose up -d)?</td></tr>`;
    return;
  }
  topicsCache = r.data;
  $("#topicsBody").innerHTML = r.data.length === 0 ? `<tr><td colspan="7" class="empty">No hay topics.</td></tr>` : r.data.map((t) => {
    const total = Math.max(1, t.details.reduce((s, p) => s + (p.end - p.begin), 0));
    const parts = t.details.map((p) => `<span style="width:${(100 * (p.end - p.begin) / total).toFixed(1)}%" title="partición ${p.partition}: ${fmt(p.end - p.begin)} (offsets ${fmt(p.begin)}–${fmt(p.end)}), líder ${p.leader}, ISR [${p.isr.join(", ")}]"></span>`).join("");
    const legend = t.details.map((p) => `p${p.partition}: ${fmt(p.end - p.begin)}`).join(" · ");
    return `<tr><td><code>${esc(t.name)}</code></td><td class="num">${t.partitions}</td><td class="num">${t.replicationFactor}</td>
      <td>${esc(t.cleanupPolicy)}</td><td class="num">${fmt(t.messages)}</td>
      <td class="wide"><div class="parts">${parts}</div><div class="legend">${legend}</div></td>
      <td><a href="#mensajes" data-topic="${esc(t.name)}">ver</a></td></tr>`;
  }).join("");
  const orders = r.data.find((t) => t.name === "orders");
  $("#kpiOrders").textContent = orders ? fmt(orders.messages) : "–";
  syncTopicSelect();
}
$("#topicsBody").addEventListener("click", (e) => {
  const t = e.target.closest("[data-topic]");
  if (t) { $("#msgTopic").value = t.dataset.topic; setTimeout(loadMessages, 0); }
});

async function loadGroups() {
  const r = await api("/api/kafka/groups");
  const box = $("#groups");
  if (!r.ok) { box.innerHTML = `<p class="empty">Kafka no responde.</p>`; return; }
  // Los grupos con UUID de LiveFeeds (uno por arranque de analytics-service) se agrupan al final.
  const groups = r.data.sort((a, b) => (a.groupId.startsWith("analytics-sse") - b.groupId.startsWith("analytics-sse")) || a.groupId.localeCompare(b.groupId));
  box.innerHTML = groups.length === 0 ? `<p class="empty">No hay grupos de consumidores.</p>` : groups.map((g) => {
    const rows = g.partitions.map((p) => `<div class="part-row"><span><code>${esc(p.topic)}</code>-${p.partition}</span>
      <span class="meter"><span style="width:${p.end ? (100 * p.lag / p.end).toFixed(1) : 0}%;background:var(--warn)" title="pendiente: ${fmt(p.lag)} de ${fmt(p.end)} mensajes"></span></span>
      <span>lag <b>${fmt(p.lag)}</b> · ${fmt(p.committed)}/${fmt(p.end)}</span></div>`).join("");
    return `<div class="group"><div class="group-head"><strong>${esc(g.groupId)}</strong>
      <span class="meta">${esc(g.state)} · ${g.members} miembro(s)${g.state === "Empty" && g.groupId.startsWith("analytics-sse") ? " · de un arranque anterior, se puede ignorar" : ""}</span>
      <span class="lag ${g.totalLag === 0 ? "zero" : "some"}">lag ${fmt(g.totalLag)}</span></div>
      ${g.partitions.length ? `<details${g.totalLag > 0 && g.state !== "Empty" ? " open" : ""}><summary>${g.partitions.length} partición(es)</summary>${rows}</details>` : ""}</div>`;
  }).join("");
  const inv = r.data.find((g) => g.groupId === "inventory-service");
  $("#kpiLag").textContent = inv ? fmt(inv.totalLag) : "–";
}

// ───────────── visor de mensajes ─────────────
function syncTopicSelect() {
  const sel = $("#msgTopic");
  const prev = sel.value;
  const names = topicsCache.map((t) => t.name);
  if (sel.options.length === names.length && [...sel.options].every((o, i) => o.value === names[i])) return;
  sel.innerHTML = names.map((n) => `<option${n === (prev || "orders") ? " selected" : ""}>${esc(n)}</option>`).join("");
}
async function loadMessages() {
  const topic = $("#msgTopic").value;
  if (!topic) return;
  const r = await api(`/api/kafka/topics/${encodeURIComponent(topic)}/messages?limit=${$("#msgLimit").value}&committed=${$("#msgCommitted").checked}`);
  const body = $("#msgBody");
  body.dataset.loaded = "1";
  if (!r.ok) { body.innerHTML = `<tr><td colspan="6" class="empty">No se pudo leer ${esc(topic)}.</td></tr>`; return; }
  body.innerHTML = r.data.length === 0 ? `<tr><td colspan="6" class="empty">El topic está vacío.</td></tr>` : r.data.map((m) => {
    const headers = Object.entries(m.headers || {}).map(([k, v]) => `${esc(k)}=${esc(v)}`).join("<br>");
    const value = m.value === null ? `<em>null (tombstone)</em>` : esc(m.value.length > 400 ? m.value.slice(0, 400) + "…" : m.value);
    return `<tr><td class="num">${m.partition}</td><td class="num">${fmt(m.offset)}</td><td>${time(m.timestamp)}</td>
      <td class="mono">${esc(m.key ?? "null")}</td><td class="mono">${headers}</td><td class="wide mono">${value}</td></tr>`;
  }).join("");
}
$("#msgLoad").addEventListener("click", loadMessages);
$("#msgTopic").addEventListener("change", loadMessages);
$("#msgCommitted").addEventListener("change", loadMessages);

// ───────────── DLT ─────────────
async function loadDlt() {
  const r = await api("/gw/dlt");
  if (!r.ok) {
    $("#dltBody").innerHTML = `<tr><td colspan="6" class="empty">${esc(errorText(r))}</td></tr>`;
    return;
  }
  const n = r.data.length;
  $("#dltCount").textContent = n;
  $("#dltCount").classList.toggle("alert", n > 0);
  $("#kpiDlt").textContent = fmt(n);
  $("#dltBody").innerHTML = n === 0
    ? `<tr><td colspan="6" class="empty">Sin mensajes. Pulsa «Mensaje venenoso» o «Error de negocio» en Pedidos.</td></tr>`
    : r.data.map((d) => `<tr><td>${time(d.receivedAt)}</td>
        <td><code>${esc((d.causeClass || d.exceptionClass || "").split(".").pop())}</code></td>
        <td class="num">${d.originalPartition ?? ""}</td><td class="num">${d.originalOffset ?? ""}</td>
        <td class="wide" title="${esc(d.exceptionMessage)}">${esc(shortError(d.exceptionMessage))}</td><td class="mono">${esc(d.value ?? "null")}</td></tr>`).join("");
}

/** "Listener method '...' threw exception; Cantidad no válida..." → solo la causa (el texto completo queda en el title). */
function shortError(msg) {
  let m = String(msg ?? "");
  const i = m.indexOf("threw exception; ");
  if (i >= 0) m = m.slice(i + "threw exception; ".length);
  return m.length > 160 ? m.slice(0, 160) + "…" : m;
}

// ───────────── topología ─────────────
async function loadTopology() {
  const r = await api("/gw/analytics/topology");
  $("#topology").textContent = r.ok ? r.data : errorText(r);
}
$("#topoLoad").addEventListener("click", loadTopology);

// ───────────── refrescos periódicos ─────────────
// Solo se consulta lo que se está viendo (y nada si la pestaña del navegador está oculta).
async function loadKpis() {
  await Promise.all([loadTopics(), loadGroups(), loadDlt()]);
}
function refreshCurrent() {
  if (document.hidden) return;
  switch (current) {
    case "resumen": loadKpis(); break;
    case "kafka": loadTopics(); loadGroups(); break;
    case "analitica": loadRanking(); loadSales(); break;
    case "mensajes": if (!topicsCache.length) loadTopics(); if ($("#msgAuto").checked || !$("#msgBody").dataset.loaded) loadMessages(); break;
    case "dlt": loadDlt(); break;
    case "topologia": if ($("#topology").textContent === "Cargando…") loadTopology(); break;
  }
}
setInterval(refreshCurrent, 3000);
setInterval(() => { if (!document.hidden) { loadHealth(); loadDlt(); } }, 5000);
document.addEventListener("visibilitychange", refreshCurrent);

loadHealth();
loadTopics();
loadDlt();
showTab();
