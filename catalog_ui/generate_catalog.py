"""
catalog_ui/generate_catalog.py
--------------------------------
Reads ml.vw_feature_catalog and writes a self-contained feature_catalog.html.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger("generate_catalog")
DEFAULT_OUTPUT = Path(__file__).parent / "feature_catalog.html"
DEFAULT_BLOB_PATH = "catalog/feature_catalog.html"
DEFAULT_WEB_BLOB_NAME = "Load_forecasting_feature_catalog.html"


def load_features() -> list[dict]:
    try:
        from feature_store.utils.sql import close_sql_connection, read_sql
    except ImportError:
        logger.warning("feature_store not importable - returning empty list")
        return []

    # Step 8 in run_all may have just used the shared SQL helper. Reset it here so
    # catalog generation always reads the registry view on a clean connection.
    close_sql_connection()

    df = read_sql(
        """
        SELECT
            feature_name,
            feature_set,
            version,
            category,
            dtype,
            unit,
            nullable,
            description,
            tags,
            load_profile,
            source_layer,
            adls_path,
            index_columns,
            pipeline_script,
            refresh_schedule,
            grain,
            notes,
            materialisation_status,
            last_materialised,
            rows_last_written
        FROM ml.vw_feature_catalog
        ORDER BY feature_set, feature_name
        """
    )

    features: list[dict] = []
    for _, row in df.iterrows():
        profiles = [p.strip() for p in str(row.get("load_profile") or "").split("/") if p.strip()]
        path = row.get("adls_path") or ""
        feat_name = row.get("feature_name") or ""
        fs_name = row.get("feature_set") or ""
        last_run = row.get("last_materialised")
        last_run_str = last_run.isoformat() if hasattr(last_run, "isoformat") else str(last_run or "")

        direct_snippet = (
            "import pyarrow.dataset as ds\n"
            "from adlfs import AzureBlobFileSystem\n\n"
            f"dataset_path = 'features/{path}/'\n"
            "ACCOUNT_NAME = '<account>'\n"
            "ACCOUNT_KEY = '<key>'\n\n"
            "ds_arrow = ds.dataset(\n"
            "    dataset_path,\n"
            "    filesystem=AzureBlobFileSystem(\n"
            "        account_name=ACCOUNT_NAME,\n"
            "        account_key=ACCOUNT_KEY,\n"
            "    ),\n"
            "    format='parquet',\n"
            "    partitioning='hive',\n"
            ")\n\n"
            "table = ds_arrow.to_table(\n"
            "    filter=(ds.field('year') == 2025) & (ds.field('month') == 5)\n"
            ")\n"
            "df_arrow = table.to_pandas()\n"
            "print(df_arrow.head())\n"
            f"# column: {feat_name}"
        )
        api_snippet = (
            "from feature_store.retrieval.get_features import get_features\n"
            f"df = get_features(['{feat_name}'], start='2024-01-01', end='2024-12-31')"
        )
        sql_snippet = (
            "import pyodbc, pandas as pd\n"
            "conn = pyodbc.connect('<conn_str>')\n"
            "df = pd.read_sql(\n"
            f"    'SELECT load_profile, weather_zone, obs_ts, {feat_name}'\n"
            "    ' FROM ml.features_online'\n"
            "    ' WHERE obs_ts >= DATEADD(hour,-48,GETUTCDATE())', conn)"
        )

        features.append(
            {
                "id": f"{fs_name}__{feat_name}",
                "name": feat_name,
                "featureSet": fs_name,
                "profiles": profiles,
                "category": row.get("category") or "",
                "source": row.get("source_layer") or "",
                "path": path,
                "indexColumns": [
                    c.strip()
                    for c in str(row.get("index_columns") or "").split(",")
                    if c.strip()
                ],
                "dtype": row.get("dtype") or "float",
                "unit": row.get("unit") or "",
                "nullable": bool(row.get("nullable", True)),
                "grain": row.get("grain") or "hourly",
                "refresh": row.get("refresh_schedule") or "0 2 * * *",
                "description": row.get("description") or "",
                "notes": (row.get("notes") or "")[:200],
                "tags": [t.strip() for t in str(row.get("tags") or "").split(",") if t.strip()],
                "status": row.get("materialisation_status") or "PENDING",
                "lastRun": last_run_str,
                "rowsWritten": int(row.get("rows_last_written") or 0),
                "directSnippet": direct_snippet,
                "apiSnippet": api_snippet,
                "sqlSnippet": sql_snippet,
            }
        )

    return features


def build_html(features: list[dict], generated_at: str) -> str:
    features_json = json.dumps(features, ensure_ascii=False)
    feature_set_count = len({f["featureSet"] for f in features})

    html = """<!DOCTYPE html>
<html lang=\"en\">
<head>
<meta charset=\"UTF-8\"/>
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"/>
<title>Feature Catalog - Load Forecasting</title>
<style>
:root{--bg:#f8f9fc;--panel:#fff;--ink:#0f172a;--muted:#64748b;--line:#e2e8f0;--soft:#f1f5f9;--selected:#eff6ff;--selected-line:#93c5fd;}
*{box-sizing:border-box}body{margin:0;font-family:Consolas,\"Courier New\",monospace;background:var(--bg);color:var(--ink)}
.page{display:grid;grid-template-columns:minmax(340px,44%) minmax(380px,56%);min-height:100vh}.left,.right{padding:16px}.right{background:var(--panel);border-left:1px solid var(--line)}
.hero,.toolbar,.card,.box,pre{background:var(--panel);border:1px solid var(--line);border-radius:10px}.hero{padding:16px 18px;margin-bottom:12px}.toolbar{padding:12px;margin-bottom:12px}
.title{font-size:20px;font-weight:700}.subtitle{margin-top:6px;color:var(--muted);font-size:12px;line-height:1.5}.toolbar-row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
input,select{border:1px solid var(--line);border-radius:8px;padding:8px 10px;font:inherit;font-size:12px;background:#fff;color:var(--ink)}input{width:260px;max-width:100%}.count{margin-left:auto;color:var(--muted);font-size:12px}
.list{display:grid;gap:8px}.card{padding:12px;cursor:pointer}.card:hover{background:#fbfdff}.card.active{background:var(--selected);border-color:var(--selected-line)}
.card-title{font-size:14px;font-weight:700;margin-bottom:6px}.meta{font-size:11px;color:var(--muted);line-height:1.5}.desc{font-size:12px;color:#334155;line-height:1.5;margin-top:6px}
.badges{display:flex;gap:6px;flex-wrap:wrap;margin-top:8px}.badge{font-size:10px;color:var(--muted);background:var(--soft);border:1px solid var(--line);border-radius:999px;padding:3px 8px}
.empty{padding:22px;color:var(--muted);background:var(--panel);border:1px solid var(--line);border-radius:10px}.detail-title{font-size:18px;font-weight:700}.detail-sub{color:var(--muted);font-size:12px;margin:6px 0 14px 0}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-bottom:14px}.box{padding:10px}.label{font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:#94a3b8;margin-bottom:6px}.value{font-size:12px;line-height:1.5;word-break:break-word}
.section-title{font-size:12px;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;font-weight:700;margin:18px 0 8px 0}pre{margin:0 0 12px 0;padding:12px;overflow:auto;background:#0f172a;color:#e2e8f0;font-size:11px;line-height:1.6}.note{border:1px solid #a5f3fc;background:#ecfeff;color:#155e75;border-radius:10px;padding:10px 12px;font-size:12px;line-height:1.5}
.powerbi-grid{display:grid;grid-template-columns:1fr;gap:12px;margin-top:8px}.powerbi-card{border:1px solid #d8e3f0;background:linear-gradient(180deg,#ffffff,#f7fbff);border-radius:12px;padding:14px;box-shadow:0 6px 18px rgba(15,23,42,.04)}.powerbi-head{display:flex;justify-content:space-between;gap:10px;align-items:flex-start;margin-bottom:10px}.powerbi-title{font-size:13px;font-weight:700;line-height:1.4}.powerbi-kicker{font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:#3b82f6;background:#eff6ff;border:1px solid #bfdbfe;border-radius:999px;padding:4px 8px;white-space:nowrap}.powerbi-label{font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:#94a3b8;margin-bottom:6px}.powerbi-path{font-size:12px;line-height:1.7;color:#0f172a;background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:10px 12px}.powerbi-path code{font-family:Consolas,"Courier New",monospace;font-size:11px}.powerbi-body{margin-top:10px;font-size:12px;line-height:1.65;color:#475569}.powerbi-query{margin-top:12px;border:1px solid #dbeafe;border-radius:10px;overflow:hidden;background:#f8fbff}.powerbi-query .powerbi-label{margin:0;padding:8px 10px;background:#eff6ff;border-bottom:1px solid #dbeafe;color:#3b82f6}.powerbi-query pre{margin:0;border:0;border-radius:0;background:#0f172a}.powerbi-best{margin-top:12px;padding-top:10px;border-top:1px dashed var(--line);font-size:11px;color:#475569;line-height:1.6}.powerbi-best strong{color:#0f172a}
@media (max-width:960px){.page{grid-template-columns:1fr}.right{border-left:0;border-top:1px solid var(--line)}.grid{grid-template-columns:1fr}}
</style>
</head>
<body>
<div class=\"page\">
<section class=\"left\"><div class=\"hero\"><div class=\"title\">Feature Catalog</div><div class=\"subtitle\" id=\"subtitle\"></div></div><div class=\"toolbar\"><div class=\"toolbar-row\"><input id=\"search\" type=\"text\" placeholder=\"Search features, descriptions, sets, tags\"/><select id=\"profile\"><option value=\"ALL\">All profiles</option><option value=\"WR\">WR</option><option value=\"BUS\">BUS</option><option value=\"PV\">PV</option></select><select id=\"category\"><option value=\"ALL\">All categories</option></select><span class=\"count\" id=\"count\"></span></div></div><div id=\"list\" class=\"list\"></div></section>
<aside class=\"right\"><div id=\"detail\" class=\"empty\">Select a feature to inspect its metadata and access snippets.</div></aside>
</div>
<script id=\"catalog-data\" type=\"application/json\">__FEATURES_JSON__</script>
<script>
const FEATURES = JSON.parse(document.getElementById("catalog-data").textContent);
const listEl = document.getElementById("list");
const detailEl = document.getElementById("detail");
const searchEl = document.getElementById("search");
const profileEl = document.getElementById("profile");
const categoryEl = document.getElementById("category");
const countEl = document.getElementById("count");
let selectedId = FEATURES[0] ? FEATURES[0].id : null;
document.getElementById("subtitle").textContent = "Load Forecasting - __FEATURE_COUNT__ features - __SET_COUNT__ feature sets - Generated __GENERATED_AT__";
const categories = [...new Set(FEATURES.map(f => f.category).filter(Boolean))].sort();
for (const category of categories) {
  const opt = document.createElement("option");
  opt.value = category;
  opt.textContent = category;
  categoryEl.appendChild(opt);
}
function esc(v) { return String(v ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/\"/g, "&quot;"); }
function formatPowerBi(sectionText) {
  const parts = String(sectionText || "").split("\\n\\n");
  const title = parts[0] || "";
  const useCase = (parts[1] || "").replace(/^Use case:\\s*/, "");
  const body = parts[2] || "";
  const bestFor = (parts[3] || "").replace(/^Best for:\\s*/, "");
  return { title, useCase, body, bestFor };
}
function splitPowerBiBody(bodyText) {
  const text = String(bodyText || "").trim();
  const sentences = text.split(/\\.\\s+(?=[A-Z<])/);
  if (!sentences.length) return { primary: "", secondary: "" };
  const primary = sentences[0].endsWith(".") ? sentences[0] : sentences[0] + ".";
  const secondary = sentences.slice(1).join(". ").trim();
  return { primary, secondary };
}
function featureDataType(selected) {
  return [selected.dtype, selected.unit].filter(Boolean).join(" ");
}
function inferPowerBiUseCases(selected) {
  const name = String(selected.name || "").toLowerCase();
  const category = String(selected.category || "").toLowerCase();
  const path = String(selected.path || "").toLowerCase();

  if (name.includes("temp") || name.includes("hdd") || name.includes("cdd") || name.includes("heat") || name.includes("wind_chill")) {
    return {
      featureOnly: `seasonal trends for ${selected.name}, weather sensitivity banding, and profile-level drift checks`,
      featureLoad: `${selected.name} vs actual kWh scatter, temperature/load elasticity, and hour-by-hour driver overlays`,
    };
  }
  if (name.includes("weekend") || name.includes("holiday") || name.includes("season") || category.includes("calendar")) {
    return {
      featureOnly: `${selected.name} distribution checks, event-day coverage, and calendar segmentation quality`,
      featureLoad: `${selected.name} load shape comparison, weekday-vs-weekend contrast, and holiday demand analysis`,
    };
  }
  if (category.includes("cyclic") || name.includes("_sin") || name.includes("_cos")) {
    return {
      featureOnly: `${selected.name} cyclic continuity, encoding validation, and seasonal pattern visualisation`,
      featureLoad: `${selected.name} vs hourly load timing, cyclical load overlays, and phase-shift analysis`,
    };
  }
  if (path.includes("weather_weighted")) {
    return {
      featureOnly: `${selected.name} spatial weather weighting checks, null-rate monitoring, and zone-level drift review`,
      featureLoad: `${selected.name} vs actual kWh scatter, weather-driven correlation, and zone-by-zone load response`,
    };
  }
  if (path.includes("lag") || path.includes("mva")) {
    return {
      featureOnly: `${selected.name} lag stability, delayed signal validation, and feature distribution monitoring`,
      featureLoad: `${selected.name} vs actual kWh dependency checks, autocorrelation review, and short-term driver analysis`,
    };
  }
  return {
    featureOnly: `${selected.name} distribution checks, null-rate monitoring, and time-trend review`,
    featureLoad: `${selected.name} vs actual kWh correlation, feature impact analysis, and time-series comparison`,
  };
}
function renderPowerBiCard(sectionText) {
  const info = formatPowerBi(sectionText);
  const body = splitPowerBiBody(info.body);
  const queryMatch = String(sectionText || "").match(/SQL Snippet:\\n\\n([\\s\\S]*)$/);
  const query = queryMatch ? queryMatch[1].trim() : "";
  return `
    <div class="powerbi-card">
      <div class="powerbi-head">
        <div class="powerbi-title">${esc(info.title)}</div>
        <div class="powerbi-kicker">${esc(info.useCase)}</div>
      </div>
      <div class="powerbi-label">How To Access</div>
      <div class="powerbi-path"><code>${esc(body.primary)}</code></div>
      ${body.secondary ? `<div class="powerbi-body">${esc(body.secondary)}</div>` : ""}
      ${query ? `<div class="powerbi-query"><div class="powerbi-label">SQL Snippet</div><pre>${esc(query)}</pre></div>` : ""}
      <div class="powerbi-best"><strong>Best for:</strong> ${esc(info.bestFor)}</div>
    </div>
  `;
}
function getIndexCols(selected) {
  if (Array.isArray(selected.indexColumns) && selected.indexColumns.length) return selected.indexColumns;
  const path = selected.path || "";
  if (path.includes("cyclic_features") || path.includes("calendar_features")) return ["obs_ts"];
  return ["load_profile", "weather_zone", "obs_ts"];
}
function buildAccess(selected) {
  const indexCols = getIndexCols(selected);
  const adlsCols = [...indexCols, selected.name];
  const adlsColsCode = adlsCols.map(c => `"${c}"`).join(", ");
  const onlineColsCode = ["load_profile", "weather_zone", "obs_ts", selected.name].map(c => `[${c}]`).join(", ");
  const adlsBaseUrl = "https://chariotfeaturestoresa.dfs.core.windows.net";
  const adlsFullPath = `${adlsBaseUrl}/features/${selected.path}/`;
  const dataType = featureDataType(selected);
  const useCases = inferPowerBiUseCases(selected);
  return {
    summary:
      "Recommended: use ADLS for historical and training access. Use the convenience API only when registry SQL and ADLS are both configured. Use ml.features_online only for the recent online serving window.",
    helperSnippet:
      "import pyarrow.dataset as ds\\n" +
      "from adlfs import AzureBlobFileSystem\\n\\n" +
      `dataset_path = "${adlsFullPath}"\\n` +
      "ACCOUNT_NAME = \\"<account>\\"\\n" +
      "ACCOUNT_KEY = \\"<key>\\"\\n\\n" +
      "ds_arrow = ds.dataset(\\n" +
      "    dataset_path,\\n" +
      "    filesystem=AzureBlobFileSystem(\\n" +
      "        account_name=ACCOUNT_NAME,\\n" +
      "        account_key=ACCOUNT_KEY,\\n" +
      "    ),\\n" +
      "    format=\\"parquet\\",\\n" +
      "    partitioning=\\"hive\\",\\n" +
      ")\\n\\n" +
      "table = ds_arrow.to_table(\\n" +
      "    filter=(ds.field(\\"year\\") == 2025) & (ds.field(\\"month\\") == 5)\\n" +
      ")\\n" +
      "df_arrow = table.to_pandas()\\n" +
      "print(df_arrow.head())",
    directSnippet:
      "import pyarrow.dataset as ds\\n" +
      "from adlfs import AzureBlobFileSystem\\n\\n" +
      `dataset_path = "${adlsFullPath}"\\n` +
      "ACCOUNT_NAME = \\"<account>\\"\\n" +
      "ACCOUNT_KEY = \\"<key>\\"\\n\\n" +
      "ds_arrow = ds.dataset(\\n" +
      "    dataset_path,\\n" +
      "    filesystem=AzureBlobFileSystem(\\n" +
      "        account_name=ACCOUNT_NAME,\\n" +
      "        account_key=ACCOUNT_KEY,\\n" +
      "    ),\\n" +
      "    format=\\"parquet\\",\\n" +
      "    partitioning=\\"hive\\",\\n" +
      ")\\n\\n" +
      "table = ds_arrow.to_table(\\n" +
      "    filter=(ds.field(\\"year\\") == 2025) & (ds.field(\\"month\\") == 5)\\n" +
      ")\\n" +
      "df_arrow = table.to_pandas()\\n" +
      "print(df_arrow.head())",
    apiSnippet:
      "from feature_store.retrieval.get_features import get_features\\n\\n" +
      `df = get_features(["${selected.name}"], start="2024-01-01", end="2024-01-07")\\n` +
      "# Requires registry SQL + ADLS connectivity",
    registrySnippet:
      "import pyodbc, pandas as pd\\n\\n" +
      "conn = pyodbc.connect(\\"<conn_str>\\")\\n" +
      "df = pd.read_sql(\\n" +
      `    "SELECT * FROM ml.vw_feature_catalog WHERE feature_name = \\'${selected.name}\\'",\\n` +
      "    conn,\\n" +
      ")",
    onlineSnippet:
      "# Use this only if the feature has been synced into ml.features_online\\n" +
      "import pyodbc, pandas as pd\\n\\n" +
      "conn = pyodbc.connect(\\"<conn_str>\\")\\n" +
      "df = pd.read_sql(\\n" +
      `    "SELECT ${onlineColsCode} FROM ml.features_online " +\\n` +
      "    \\"WHERE obs_ts >= DATEADD(hour, -504, GETUTCDATE())\\",\\n" +
      "    conn,\\n" +
      ")",
    onlineNote:
      "ml.features_online is a recent 21-day serving table, not the full historical store. If this query fails because the column is missing or stale, read the feature from ADLS instead.",
    powerBiFeatureOnly:
      "Features only\\n\\n" +
      "Use case: distributions, null rates, time trends\\n\\n" +
      `Get Data -> Azure Data Lake Storage Gen2 -> navigate to ${adlsFullPath} -> select Parquet and focus on the ${selected.name} column. ` +
      `Power BI auto-detects schema, and this feature set (${selected.featureSet}) will load as its own table with ${dataType || "typed"} values. ` +
      "Schedule dataset refresh after the 02:00 UTC daily run.\\n\\n" +
      `Best for: ${useCases.featureOnly}.`,
    powerBiFeatureLoad:
      "Features + actual load together\\n\\n" +
      "Use case: correlation, driver analysis\\n\\n" +
      "Get Data -> Azure SQL Database -> connect to <server>.database.windows.net -> use DirectQuery mode. " +
      `Use ml.vw_feature_catalog to resolve which load profiles apply to ${selected.name}, then aggregate load from ce_st_lf.main_cleaned_data_tbl to the load_profile, weather_zone, obs_ts level before joining to ml.features_online. ` +
      `This is especially useful when ${selected.name} needs to be analysed against profile-specific actual load rather than raw premise-level rows.\\n\\n` +
      `Best for: ${useCases.featureLoad}.\\n\\n` +
      "SQL Snippet:\\n\\n" +
      `WITH feature_catalog AS (\\n` +
      `    SELECT feature_name, load_profile\\n` +
      `    FROM ml.vw_feature_catalog\\n` +
      `    WHERE feature_name = '${selected.name}'\\n` +
      `), raw_profiles AS (\\n` +
      `    SELECT DISTINCT LTRIM(RTRIM(value)) AS load_profile\\n` +
      `    FROM feature_catalog\\n` +
      `    CROSS APPLY string_split(load_profile, '/')\\n` +
      `), expanded_profiles AS (\\n` +
      `    SELECT 'RESHIPV' AS load_profile FROM raw_profiles WHERE load_profile = 'PV'\\n` +
      `    UNION\\n` +
      `    SELECT 'RESLOPV' AS load_profile FROM raw_profiles WHERE load_profile = 'PV'\\n` +
      `    UNION\\n` +
      `    SELECT 'RESHIWR' AS load_profile FROM raw_profiles WHERE load_profile = 'WR'\\n` +
      `    UNION\\n` +
      `    SELECT 'RESLOWR' AS load_profile FROM raw_profiles WHERE load_profile = 'WR'\\n` +
      `    UNION\\n` +
      `    SELECT load_profile FROM raw_profiles WHERE load_profile NOT IN ('PV', 'WR')\\n` +
      `), aggregated_load AS (\\n` +
      `    SELECT\\n` +
      `        l.Cust_Profile AS load_profile,\\n` +
      `        l.WeatherZone AS weather_zone,\\n` +
      `        DATEADD(hour, l.HourOfDay, CAST(l.UsageDate AS datetime)) AS obs_ts,\\n` +
      `        SUM(l.Net_kwh) AS net_kwh\\n` +
      `    FROM ce_st_lf.main_cleaned_data_tbl l\\n` +
      `    INNER JOIN expanded_profiles vp\\n` +
      `        ON l.Cust_Profile = vp.load_profile\\n` +
      `    WHERE DATEADD(hour, l.HourOfDay, CAST(l.UsageDate AS datetime)) >= DATEADD(day, -21, GETUTCDATE())\\n` +
      `    GROUP BY\\n` +
      `        l.Cust_Profile,\\n` +
      `        l.WeatherZone,\\n` +
      `        DATEADD(hour, l.HourOfDay, CAST(l.UsageDate AS datetime))\\n` +
      `)\\n` +
      `SELECT\\n` +
      `    al.load_profile,\\n` +
      `    f.weather_zone,\\n` +
      `    f.obs_ts,\\n` +
      `    f.[${selected.name}] AS [${selected.name}],\\n` +
      `    al.net_kwh\\n` +
      `FROM ml.features_online f\\n` +
      `INNER JOIN aggregated_load al\\n` +
      `    ON f.load_profile = al.load_profile\\n` +
      `   AND f.weather_zone = al.weather_zone\\n` +
      `   AND f.obs_ts = al.obs_ts\\n` +
      `WHERE f.[${selected.name}] IS NOT NULL\\n` +
      `ORDER BY al.load_profile, f.weather_zone, f.obs_ts;`,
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
    <div class="section-title">ADLS via pyarrow.dataset</div>
    <pre>${esc(access.helperSnippet)}</pre>
    <div class="section-title">ADLS via pyarrow.dataset Copy</div>
    <pre>${esc(access.directSnippet)}</pre>
    <div class="section-title">Convenience API</div>
    <pre>${esc(access.apiSnippet)}</pre>
    <div class="section-title">Registry Metadata in SQL</div>
    <pre>${esc(access.registrySnippet)}</pre>
    <div class="section-title">Online Serving SQL</div>
    <pre>${esc(access.onlineSnippet)}</pre>
    <div class="note">${esc(access.onlineNote)}</div>
    <div class="section-title">Power BI</div>
    <div class="powerbi-grid">
      ${renderPowerBiCard(access.powerBiFeatureOnly)}
      ${renderPowerBiCard(access.powerBiFeatureLoad)}
    </div>
  `;
}
searchEl.addEventListener("input", () => { renderList(); renderDetail(); });
profileEl.addEventListener("change", () => { renderList(); renderDetail(); });
categoryEl.addEventListener("change", () => { renderList(); renderDetail(); });
renderList();
renderDetail();
</script>
</body>
</html>"""

    return (
        html.replace("__FEATURES_JSON__", features_json)
        .replace("__FEATURE_COUNT__", str(len(features)))
        .replace("__SET_COUNT__", str(feature_set_count))
        .replace("__GENERATED_AT__", generated_at)
    )


def upload_catalog_to_adls(html: str, blob_path: str = DEFAULT_BLOB_PATH) -> str:
    """Upload the generated catalog HTML into the configured ADLS container."""
    from feature_store.utils.adls import write_text

    blob_path = blob_path.lstrip("/")
    write_text(html, blob_path)
    logger.info(f"  Catalog uploaded -> {blob_path}")
    return blob_path


def upload_catalog_to_static_website(
    html: str,
    blob_name: str = DEFAULT_WEB_BLOB_NAME,
) -> str:
    """Upload the generated catalog HTML into the storage account $web container."""
    from azure.storage.blob import BlobServiceClient, ContentSettings
    from config.settings import settings

    blob_name = blob_name.lstrip("/")
    service = BlobServiceClient(
        account_url=f"https://{settings.adls.account_name}.blob.core.windows.net",
        credential=settings.adls.account_key,
    )
    container = service.get_container_client("$web")
    try:
        container.create_container()
    except Exception:
        pass

    container.upload_blob(
        name=blob_name,
        data=html.encode("utf-8"),
        overwrite=True,
        content_settings=ContentSettings(content_type="text/html; charset=utf-8"),
    )
    logger.info(f"  Catalog static website uploaded -> $web/{blob_name}")
    return blob_name


def generate(output_path: Path | None = None) -> Path:
    from config.settings import CATALOG_OUTPUT_PATH

    output_path = output_path or (Path(CATALOG_OUTPUT_PATH) if CATALOG_OUTPUT_PATH else DEFAULT_OUTPUT)
    output_path = Path(output_path)

    logger.info("Generating feature catalog...")
    features = load_features()
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    html = build_html(features, generated_at)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html, encoding="utf-8")
    size_kb = output_path.stat().st_size // 1024
    logger.info(f"  Catalog written -> {output_path}  ({size_kb} KB, {len(features)} features)")
    upload_catalog_to_static_website(html)
    return output_path


def generate_and_upload(
    output_path: Path | None = None,
    blob_path: str = DEFAULT_BLOB_PATH,
) -> tuple[Path, str]:
    """Generate the catalog locally and upload the same HTML to ADLS."""
    local_path = generate(output_path)
    html = local_path.read_text(encoding="utf-8")
    uploaded_path = upload_catalog_to_adls(html, blob_path=blob_path)
    return local_path, uploaded_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
    parser = argparse.ArgumentParser(description="Regenerate feature_catalog.html")
    parser.add_argument("--output", "-o", help="Output path for the HTML file")
    parser.add_argument("--upload-blob", help="Also upload the generated HTML to this ADLS blob path")
    args = parser.parse_args()
    if args.upload_blob:
        out, blob = generate_and_upload(
            Path(args.output) if args.output else None,
            blob_path=args.upload_blob,
        )
        print(f"Done: {out} | uploaded: {blob}")
    else:
        out = generate(Path(args.output) if args.output else None)
        print(f"Done: {out}")
