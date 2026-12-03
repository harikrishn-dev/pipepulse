const state = { batches: [] };

function esc(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function fmtInr(v) {
  return `₹${Number(v || 0).toLocaleString("en-IN", { maximumFractionDigits: 0 })}`;
}

async function getJson(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return r.json();
}

async function postJson(url, body) {
  const r = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const d = await r.json();
  if (!r.ok) throw new Error(d.detail || `HTTP ${r.status}`);
  return d;
}

function renderLineage(lineage) {
  const pos = {
    source: [30, 80],
    bronze: [210, 80],
    contract: [390, 80],
    silver: [580, 34],
    quarantine: [580, 126],
    gold_fact: [790, 18],
    gold_dims: [790, 82],
    drift: [790, 146],
  };
  const colors = {
    Source: "#64748b",
    Bronze: "#d97706",
    "Quality Gate": "#6366f1",
    Silver: "#38bdf8",
    Quarantine: "#f43f5e",
    Gold: "#10b981",
    Observability: "#a78bfa",
  };
  const edges = lineage.edges
    .map((e) => {
      const [x1, y1] = pos[e.from];
      const [x2, y2] = pos[e.to];
      return `<line x1="${x1 + 150}" y1="${y1 + 24}" x2="${x2}" y2="${y2 + 24}" stroke="#334155" stroke-width="2" />`;
    })
    .join("");
  const nodes = lineage.nodes
    .map((n) => {
      const [x, y] = pos[n.id];
      const c = colors[n.layer] || "#10b981";
      return `
        <g transform="translate(${x},${y})">
          <rect width="150" height="48" rx="8" fill="#0d1424" stroke="${c}" stroke-width="1.6"/>
          <text x="10" y="18" fill="${c}" font-size="10" font-weight="700">${esc(n.layer.toUpperCase())}</text>
          <text x="10" y="34" fill="#f1f5f9" font-size="10.5">${esc(n.label.slice(0, 21))}</text>
          <text x="142" y="18" text-anchor="end" fill="#cbd5e1" font-size="10" font-weight="700">${n.rows}</text>
        </g>`;
    })
    .join("");
  document.getElementById("lineage-svg-wrap").innerHTML =
    `<svg viewBox="0 0 970 210" width="100%" height="210">${edges}${nodes}</svg>`;
}

async function loadAll() {
  const [ov, lin, contract, quarantine] = await Promise.all([
    getJson("/api/v1/overview"),
    getJson("/api/v1/lineage"),
    getJson("/api/v1/contracts/active"),
    getJson("/api/v1/quarantine?limit=30"),
  ]);
  state.batches = ov.batches;
  const k = ov.kpis;
  document.getElementById("k-bronze").textContent = k.bronze_rows;
  document.getElementById("k-silver").textContent = k.silver_rows;
  document.getElementById("k-quarantine").textContent = k.quarantined_rows;
  document.getElementById("k-rev").textContent = fmtInr(k.total_net_revenue);
  document.getElementById("k-dims").textContent = `${k.dim_customers} customers · ${k.dim_products} SKUs · ${k.total_batches} batches`;

  renderLineage(lin);

  document.getElementById("batches-tbody").innerHTML = ov.batches
    .map(
      (b) => `
      <tr>
        <td><strong>${esc(b.batch_label)}</strong></td>
        <td>${esc(b.source_name)}</td>
        <td>${b.raw_rows}</td>
        <td>${b.deduped_rows}</td>
        <td>${b.silver_rows}</td>
        <td><span class="badge ${b.quarantined_rows > 0 ? "badge-warn" : "badge-ok"}">${b.quarantined_rows} (${(b.quarantine_rate * 100).toFixed(1)}%)</span></td>
        <td><span class="badge ${b.status === "SUCCEEDED" ? "badge-ok" : "badge-bad"}">${esc(b.status)}</span></td>
        <td>${b.duration_ms} ms</td>
      </tr>`
    )
    .join("");

  document.getElementById("contract-ver").textContent = `v${contract.version}`;
  document.getElementById("contract-yaml").textContent = JSON.stringify(contract, null, 2);

  document.getElementById("quarantine-list").innerHTML = quarantine.length
    ? quarantine
        .map(
          (q) => `
        <div class="q-card">
          <div><strong>Order:</strong> ${esc(q.order_id || "(missing)")} · <span class="meta">${esc(q.batch_id)}</span></div>
          <div style="margin-top:4px;color:#fda4af;"><strong>Failed Rules:</strong> ${q.failed_rules.map(esc).join(", ")}</div>
        </div>`
        )
        .join("")
    : `<div class="meta">No quarantined rows.</div>`;

  const opts = ov.batches
    .map((b) => `<option value="${esc(b.batch_id)}">${esc(b.batch_label)} (${b.silver_rows} silver)</option>`)
    .join("");
  document.getElementById("drift-base").innerHTML = opts;
  document.getElementById("drift-target").innerHTML = opts;
  if (ov.batches.length >= 2) {
    document.getElementById("drift-base").value = ov.batches[ov.batches.length - 1].batch_id;
    document.getElementById("drift-target").value = ov.batches[0].batch_id;
  }
}

async function runDrift() {
  const base = document.getElementById("drift-base").value;
  const targ = document.getElementById("drift-target").value;
  const res = await postJson("/api/v1/drift/analyze", {
    baseline_batch_id: base,
    target_batch_id: targ,
  });
  const banner = document.getElementById("drift-banner");
  banner.className = `banner banner-${res.overall_status}`;
  banner.innerHTML = `<strong>Status: ${esc(res.overall_status)}</strong> · Drifted Features: ${res.drifted_features} · Volume Z-Score: ${res.volume_z_score} (${res.baseline_rows} → ${res.target_rows} rows)`;
  document.getElementById("drift-tbody").innerHTML = res.features
    .map((f) => {
      const cls = f.status === "DRIFT" ? "badge-bad" : f.status === "WARN" ? "badge-warn" : "badge-ok";
      const shift = f.type === "numeric" ? `${f.baseline_mean} → ${f.target_mean}` : `${f.baseline_top} → ${f.target_top}`;
      return `
        <tr>
          <td><strong>${esc(f.feature)}</strong></td>
          <td>${esc(f.type)}</td>
          <td><strong>${f.psi}</strong></td>
          <td>${f.ks_stat !== null ? f.ks_stat : "—"}</td>
          <td>${f.p_value !== null ? f.p_value : "—"}</td>
          <td>${esc(shift)}</td>
          <td><span class="badge ${cls}">${esc(f.status)}</span></td>
        </tr>`;
    })
    .join("");
}

async function loadMarts() {
  const m = await getJson("/api/v1/marts/gold");
  document.getElementById("mart-daily-tbody").innerHTML = m.daily_rolling_revenue
    .map(
      (r) => `
      <tr>
        <td><strong>${esc(r.order_date)}</strong></td>
        <td>${r.order_count}</td>
        <td>${fmtInr(r.daily_revenue)}</td>
        <td>${fmtInr(r.avg_order_value)}</td>
        <td>${fmtInr(r.rolling_3d_avg_revenue)}</td>
        <td>${fmtInr(r.cumulative_revenue)}</td>
        <td>${r.day_over_day_delta >= 0 ? "+" : ""}${fmtInr(r.day_over_day_delta)}</td>
      </tr>`
    )
    .join("");

  document.getElementById("mart-cat-tbody").innerHTML = m.top_categories_by_region
    .map(
      (r) => `
      <tr>
        <td>${esc(r.region)}</td>
        <td>#${r.region_rank}</td>
        <td><strong>${esc(r.category)}</strong></td>
        <td>${r.orders}</td>
        <td>${fmtInr(r.net_revenue)}</td>
        <td>${r.region_revenue_share_pct}%</td>
      </tr>`
    )
    .join("");

  document.getElementById("mart-rfm-tbody").innerHTML = m.top_customers_rfm
    .map(
      (r) => `
      <tr>
        <td>#${r.spend_rank}</td>
        <td><strong>${esc(r.customer_id)}</strong></td>
        <td>${esc(r.customer_tier)}</td>
        <td>${r.frequency}</td>
        <td>${fmtInr(r.monetary_value)}</td>
        <td>Q${r.spend_quartile}</td>
      </tr>`
    )
    .join("");
}

document.addEventListener("DOMContentLoaded", async () => {
  document.querySelectorAll(".nav-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".nav-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${btn.dataset.view}`));
      if (btn.dataset.view === "drift") runDrift();
      if (btn.dataset.view === "marts") loadMarts();
    });
  });

  document.getElementById("ingest-btn").addEventListener("click", async () => {
    const profile = document.getElementById("sim-profile").value;
    const msg = document.getElementById("ingest-msg");
    msg.textContent = "Ingesting batch...";
    const res = await postJson("/api/v1/ingest/simulate", {
      batch_label: `Live Batch (${profile})`,
      profile,
      n_rows: 90,
      seed: Math.floor(Math.random() * 9000) + 100,
    });
    msg.textContent = `Ingested ${res.silver_rows} Silver / ${res.quarantined_rows} Quarantined in ${res.duration_ms} ms`;
    await loadAll();
  });

  document.getElementById("run-drift-btn").addEventListener("click", runDrift);
  await loadAll();
});
