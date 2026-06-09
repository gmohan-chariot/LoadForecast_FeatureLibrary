
const FEATURES = JSON.parse(document.getElementById("catalog-data").textContent);
const listEl = document.getElementById("list");
const detailEl = document.getElementById("detail");
const searchEl = document.getElementById("search");
const profileEl = document.getElementById("profile");
const categoryEl = document.getElementById("category");
const countEl = document.getElementById("count");
let selectedId = FEATURES[0] ? FEATURES[0].id : null;
document.getElementById("subtitle").textContent = "Load Forecasting - 96 features - 12 feature sets - Generated 2026-04-06 14:50 UTC";
const categories = [...new Set(FEATURES.map(f => f.category).filter(Boolean))].sort();
for (const category of categories) {
  const opt = document.createElement("option");
  opt.value = category;
  opt.textContent = category;
  categoryEl.appendChild(opt);
}
function esc(v) { return String(v ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
function getIndexCols(selected) {
  const path = selected.path || "";
  if (path.includes("cyclic_features") || path.includes("calendar_features")) return ["obs_ts"];
  return ["weather_zone", "obs_ts"];
}
function buildAccess(selected) {
  const indexCols = getIndexCols(selected);
  const adlsCols = [...indexCols, selected.name];
  const adlsColsCode = adlsCols.map(c => `"${c}"`).join(", ");
  const onlineColsCode = ["weather_zone", "obs_ts", selected.name].map(c => `[${c}]`).join(", ");
  return {
    summary:
      "Recommended: use ADLS for historical and training access. Use the convenience API only when registry SQL and ADLS are both configured. Use ml.features_online only for the recent online serving window.",
    helperSnippet:
      "from feature_store.utils.adls import read_parquet\\n\\n" +
      "df = read_parquet(\\n" +
      `    "${selected.path}",\\n` +
      `    columns=[${adlsColsCode}],\\n` +
      "    start=\\"2024-01-01\\",\\n" +
      "    end=\\"2024-01-07\\",\\n" +
      ")",
    directSnippet:
      "import adlfs, pandas as pd\\n\\n" +
      "fs = adlfs.AzureBlobFileSystem(account_name=\\"<account>\\", account_key=\\"<key>\\")\\n" +
      "df = pd.read_parquet(\\n" +
      `    "features/${selected.path}/",\\n` +
      "    filesystem=fs,\\n" +
      `    columns=[${adlsColsCode}],\\n` +
      "    filters=[(\\"obs_ts\\", \\">=\\", \\"2024-01-01\\")],\\n" +
      ")",
    apiSnippet:
      "from feature_store.retrieval.get_features import get_features\\n\\n" +
      `df = get_features(["${selected.name}"], start="2024-01-01", end="2024-01-07")\\n` +
      "# Requires registry SQL + ADLS connectivity",
    registrySnippet:
      "import pyodbc, pandas as pd\\n\\n" +
      "conn = pyodbc.connect(\\"<conn_str>\\")\\n" +
      "df = pd.read_sql(\\n" +
      `    "SELECT * FROM ml.vw_feature_catalog WHERE feature_name = '${selected.name}'",\\n` +
      "    conn,\\n" +
      ")",
    onlineSnippet:
      "# Use this only if the feature has been synced into ml.features_online\\n" +
      "import pyodbc, pandas as pd\\n\\n" +
      "conn = pyodbc.connect(\\"<conn_str>\\")\\n" +
      "df = pd.read_sql(\\n" +
      `    "SELECT ${onlineColsCode} FROM ml.features_online " +\\n` +
      "    " +
      "\"WHERE obs_ts >= DATEADD(hour, -48, GETUTCDATE())\",\\n" +
      "    conn,\\n" +
      ")",
    onlineNote:
      "ml.features_online is a recent serving table, not the full historical store. If this query fails because the column is missing or stale, read the feature from ADLS instead.",
  };
}
function getFiltered() {
  const q = searchEl.value.trim().toLowerCase();
  const profile = profileEl.value;
  const category = categoryEl.value;
  return FEATURES.filter(f => {
    const matchesProfile = profile === "ALL" || (f.profiles || []).includes(profile);
    const matchesCategory = category === "ALL" || f.category === category;
    const haystack = [f.name, f.featureSet, f.category, f.description, f.source, f.path, ...(f.profiles || []), ...(f.tags || [])].join(" ").toLowerCase();
    return matchesProfile && matchesCategory && (!q || haystack.includes(q));
  });
}
function renderList() {
  const rows = getFiltered();
  countEl.textContent = rows.length + " shown";
  if (!rows.some(f => f.id === selectedId)) selectedId = rows[0] ? rows[0].id : null;
  if (!rows.length) {
    listEl.innerHTML = '<div class="empty">No features match the current filters.</div>';
    detailEl.innerHTML = '<div class="empty">No feature selected.</div>';
    return;
  }
  listEl.innerHTML = rows.map(f => `
    <div class="card ${f.id === selectedId ? "active" : ""}" data-id="${esc(f.id)}">
      <div class="card-title">${esc(f.name)}</div>
      <div class="meta">${esc(f.featureSet)} - ${esc(f.category)} - ${esc((f.profiles || []).join(", "))}</div>
      <div class="desc">${esc(f.description || "")}</div>
      <div class="badges">${(f.profiles || []).map(p => `<span class="badge">${esc(p)}</span>`).join("")}<span class="badge">${esc(f.dtype || "")}</span><span class="badge">${esc(f.status || "PENDING")}</span></div>
    </div>
  `).join("");
  for (const card of listEl.querySelectorAll(".card")) {
    card.addEventListener("click", () => {
      selectedId = card.dataset.id;
      renderList();
      renderDetail();
    });
  }
}
function renderDetail() {
  const selected = FEATURES.find(f => f.id === selectedId);
  if (!selected) {
    detailEl.innerHTML = '<div class="empty">Select a feature to inspect its metadata and access snippets.</div>';
    return;
  }
  const access = buildAccess(selected);
  const fields = [["Feature set", selected.featureSet],["Profiles", (selected.profiles || []).join(", ")],["Category", selected.category],["Data type", [selected.dtype, selected.unit].filter(Boolean).join(" - ")],["Source layer", selected.source],["ADLS path", selected.path],["Grain", selected.grain],["Refresh", selected.refresh],["Nullable", selected.nullable ? "Yes" : "No"],["Status", selected.status],["Last run", selected.lastRun || "Never"],["Rows written", selected.rowsWritten ?? 0]];
  detailEl.innerHTML = `
    <div class="detail-title">${esc(selected.name)}</div>
    <div class="detail-sub">${esc(selected.featureSet)} - ${esc(selected.category)}</div>
    <div class="grid">${fields.map(([k, v]) => `<div class="box"><div class="label">${esc(k)}</div><div class="value">${esc(v)}</div></div>`).join("")}</div>
    <div class="section-title">Description</div>
    <div class="box"><div class="value">${esc(selected.description || "No description")}</div></div>
    <div class="section-title">Notes</div>
    <div class="box"><div class="value">${esc(selected.notes || "No notes")}</div></div>
    <div class="section-title">Tags</div>
    <div class="badges">${(selected.tags || []).map(t => `<span class="badge">${esc(t)}</span>`).join("") || '<span class="badge">none</span>'}</div>
    <div class="section-title">Access Guidance</div>
    <div class="note">${esc(access.summary)}</div>
    <div class="section-title">ADLS via Repo Helper</div>
    <pre>${esc(access.helperSnippet)}</pre>
    <div class="section-title">ADLS via adlfs + pandas</div>
    <pre>${esc(access.directSnippet)}</pre>
    <div class="section-title">Convenience API</div>
    <pre>${esc(access.apiSnippet)}</pre>
    <div class="section-title">Registry Metadata in SQL</div>
    <pre>${esc(access.registrySnippet)}</pre>
    <div class="section-title">Online Serving SQL</div>
    <pre>${esc(access.onlineSnippet)}</pre>
    <div class="note">${esc(access.onlineNote)}</div>
  `;
}
searchEl.addEventListener("input", () => { renderList(); renderDetail(); });
profileEl.addEventListener("change", () => { renderList(); renderDetail(); });
categoryEl.addEventListener("change", () => { renderList(); renderDetail(); });
renderList();
renderDetail();
