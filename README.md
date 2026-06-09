# Load Forecasting — Self-Managed Feature Store

Self-managed feature store built on **Azure SQL + ADLS Gen2 + Python**.
No Databricks, no AzureML Managed Feature Store, no Redis.

---

## Key design decisions

| Decision | Choice |
|---|---|
| Refresh cadence | **Daily at 02:00 UTC** (ADF or cron → `run_all.py --incremental`; defaults to a rolling meter-ready window from `today - METER_DATA_MAX_LAG_DAYS` through `today - METER_DATA_LAG_DAYS`) |
| Data grain | **Hourly** (`obs_ts` = top of each hour) |
| Offline store | **ADLS Gen2 Parquet** — partitioned `year/month/day` |
| Online store | **Azure SQL `ml.features_online`** — 48-hour rolling window |
| Cleansing | **In-memory only** inside ingestion — not persisted as a separate layer |
| DS access | **Direct ADLS or SQL** — no feature_store package required |
| Inference | **Vue pipelines run independently** — consume `ml.features_online` via SQL |

---

## Feature inventory (from CE_ST_LF__Feature_definitions.xlsx)

| Feature Set | Features | Profile |
|---|---|---|
| `weather_weighted_wr_bus` | WA_Temp, WA_Dew_Point, WA_Wind_Chill, WA_Heat_Index, WA_Wind_Speed, WA_Wind_Dir, WA_RH, WA_Cloud_Cover, WA_Precip | WR, BUS |
| `weather_weighted_pv` | Same 9 + WA_Clear_Sky_GHI, WA_Cloudy_Sky_GHI | PV |
| `cyclic_features` | HE_sin/cos, Weekday_sin/cos, Month_sin/cos, DOY_sin/cos, WOY_sin/cos, DOM_sin/cos | WR, BUS, PV |
| `calendar_features` | Is_Winter/Summer/Fall/Spring, Is_Weekend, NERC/National/State/Optional Holidays | WR, BUS, PV |
| `load_lags_pv` | lag_1, lag_2, lag_6, lag_24 | PV |
| `temp_lags_wr_bus` | WA_Temp_lag_1h–6h, WA_Wind_Chill_lag_1h–6h, WA_Heat_Index_lag_1h–6h | WR, BUS |
| `temp_mva_wr` | WA_Temp_4/6/8/12/24/48h_mva, WA_Wind_Speed_4/6/8/12/24/48h_mva | WR |
| `temp_mva_bus` | WA_Temp_3h_mva, WA_Wind_Chill_3h_mva, WA_Heat_Index_3h_mva | BUS |
| `thermal_stress` | HDD (base 45°F), CDD (base 65°F) | BUS |
| `nonlinear_weather` | Temp_Squared, Temp_Interaction_Sin, Temp_Interaction_Cos | WR, BUS |
| `delayed_mva_pv` | WA_Temp/Dew_Point/…/Clear_Sky_GHI_ma4_delay2 (×11) | PV |
| `growth_tracking` | hours_since_epoch, Active_premises | WR, BUS |
    
**Total: 98 ML features across 12 feature sets**

---

## Project structure

```
load_forecasting/
├── config/
│   ├── settings.py              # Azure SQL + ADLS config (env vars)
│   └── feature_sets.yaml        # Declarative registry of all 12 feature sets
├── feature_store/
│   ├── registry/
│   │   ├── schema.sql           # DDL: ml.feature_registry, ml.features_online, etc.
│   │   └── registry.py          # Read/write helpers for ml.feature_registry
│   ├── retrieval/
│   │   └── get_features.py      # Optional convenience API (not required for DS access)
│   └── utils/
│       ├── adls.py              # ADLS Gen2 read/write (adlfs + pyarrow)
│       ├── sql.py               # Azure SQL helpers (pyodbc, bulk_merge)
│       └── parquet.py           # Partition path helpers
├── pipelines/
│   ├── raw_to_curated/
│   │   ├── ingest_weather.py         # Raw weather → curated (% strip, datetime cast, ffill)
│   │   └── ingest_meter_readings.py  # Raw meter → curated (null drop, ffill)
│   ├── curated_to_consumption/
│   │   ├── base_feature_set.py       # Abstract base class
│   │   ├── weather_weighted.py       # WA_* for WR/BUS (MA weights)
│   │   ├── weather_weighted_pv.py    # WA_* for PV (net-load weights)
│   │   ├── cyclic_encoding.py        # HE_sin/cos, Weekday, Month, DOY, WOY, DOM
│   │   ├── calendar_features.py      # Seasons, weekend, NERC/National/State/Optional holidays
│   │   ├── lag_features_pv.py        # lag_1/2/6/24 (PV export load)
│   │   ├── temp_lags.py              # WA_Temp/Chill/HI lag_1h–6h
│   │   ├── temp_mva_wr.py            # WA_Temp/Wind_Speed 4–48h MVA (WR)
│   │   ├── temp_mva_bus.py           # WA_Temp/Chill/HI 3h MVA (BUS)
│   │   ├── thermal_stress.py         # HDD / CDD
│   │   ├── nonlinear_weather.py      # Temp², Temp×HE_sin, Temp×HE_cos
│   │   ├── delayed_mva_pv.py         # shift(2).rolling(4) for 11 PV weather vars
│   │   ├── growth_tracking.py        # hours_since_epoch, Active_premises
│   │   └── run_all.py                # Daily orchestrator (does NOT trigger Vue inference)
│   └── online_sync/
│       └── sync_to_sql.py            # ADLS → ml.features_online (48h rolling MERGE)
├── catalog_ui/
│   └── generate_catalog.py      # Reads registry → writes feature_catalog.html
├── tests/unit/
│   └── test_transforms.py       # 30 unit tests (no Azure connection required)
└── requirements.txt
```

---

## Running the pipeline

```bash
# Standard daily run (defaults to today - 5 days through today - 3 days)
python -m pipelines.curated_to_consumption.run_all --incremental

# Override the lag for a one-off run
python -m pipelines.curated_to_consumption.run_all --incremental --max-lag-days 6 --lag-days 3

# Late-arriving load repair: meter ingestion + load-impacted derived features only
python -m pipelines.curated_to_consumption.run_all --late-load-incremental

# GHI repair/backfill: regenerate weather GHI and downstream PV GHI features
python -m pipelines.backfill.ghi_backfill --start 2026-05-01 --end 2026-05-09

# Full backfill
python -m pipelines.curated_to_consumption.run_all --start 2024-01-01 --end 2024-12-31

# Dry run — validate without writing
python -m pipelines.curated_to_consumption.run_all --incremental --dry-run

# Feature pipelines only (skip ingestion if already done today)
python -m pipelines.curated_to_consumption.run_all --incremental --skip-ingestion

# Specific feature sets only
python -m pipelines.curated_to_consumption.run_all --incremental \
    --feature-sets cyclic_features calendar_features thermal_stress
```

---

## Data scientist access — no package required

### Option A: ADLS Gen2 Parquet (offline / historical)
```python
import adlfs, pandas as pd

fs = adlfs.AzureBlobFileSystem(account_name="<account>", account_key="<key>")

# Read any feature set directly
df = pd.read_parquet(
    "abfs://chariotfeaturestoresa/consumption/weather_weighted_wr_bus/",
    filesystem=fs,
    filters=[("obs_ts", ">=", "2024-01-01")],
)

# Join multiple feature sets
thermal = pd.read_parquet("abfs://chariotfeaturestoresa/consumption/thermal_stress/", filesystem=fs)
df = df.merge(thermal, on=["weather_zone", "obs_ts"], how="left")
```

### Option B: Azure SQL (online / 48-hour window — same table Vue inference uses)
```python
import pyodbc, pandas as pd

conn = pyodbc.connect(
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=<server>.database.windows.net;"
    "DATABASE=<db>;"
    "Authentication=ActiveDirectoryDefault;"
)
df = pd.read_sql(
    "SELECT * FROM ml.features_online "
    "WHERE obs_ts >= DATEADD(hour, -48, GETUTCDATE())",
    conn,
)
```

### Option C: feature_store convenience API (optional)
```python
from feature_store.retrieval.get_features import (
    get_features, get_training_dataset, list_available_features
)

# Browse registry
print(list_available_features(load_profile="WR"))

# Offline read
df = get_features(["WA_Temp", "HDD", "CDD", "HE_sin"], start="2024-01-01", end="2024-06-30")

# Point-in-time safe training dataset
training_df = get_training_dataset(
    observations=obs_df,
    feature_names=["WA_Temp", "HDD", "Is_Weekend", "NERC_Holidays"],
    timestamp_col="event_ts",
    entity_col="weather_zone",
)
```

---

## Vue inference pipeline integration

Vue inference pipelines run **independently** — they are not triggered by `run_all.py`.

```python
# Vue inference reads ml.features_online directly (no feature_store package needed)
import pyodbc, pandas as pd

conn = pyodbc.connect(conn_str)
features = pd.read_sql(
    "SELECT load_profile, weather_zone, obs_ts, WA_Temp, HDD, CDD, "
    "       Is_Weekend, NERC_Holidays, WA_Temp_lag_1h "
    "FROM   ml.features_online "
    "WHERE  obs_ts = ?",
    conn,
    params=[forecast_timestamp],
)
predictions = model.predict(features[feature_cols])
```

**Dependency**: `sync_to_sql.py` must have completed (Step 8 of `run_all.py`) before Vue inference runs.
Add a freshness guard:
```python
latest = pd.read_sql("SELECT MAX(obs_ts) AS ts FROM ml.features_online", conn).iloc[0]["ts"]
if pd.Timestamp(latest) < pd.Timestamp.utcnow() - pd.Timedelta("26h"):
    raise RuntimeError("ml.features_online is stale — wait for daily pipeline")
```

---

## Running tests

```bash
pip install pytest
pytest tests/unit/test_transforms.py -v
# 30 tests, no Azure connection required
```

---

## Environment variables

| Variable | Description |
|---|---|
| `SQL_SERVER` | Azure SQL server FQDN |
| `SQL_DATABASE` | Database name |
| `SQL_USERNAME` / `SQL_PASSWORD` | SQL auth (omit if using managed identity) |
| `ADLS_ACCOUNT_NAME` | Storage account name |
| `ADLS_ACCOUNT_KEY` | Storage account key (omit if using managed identity) |
| `USE_MANAGED_IDENTITY` | Set `true` to use Azure Managed Identity for both SQL and ADLS |
| `METER_DATA_LAG_DAYS` | Latest day to process in `--incremental`, counted back from today (default: `3`) |
| `METER_DATA_MAX_LAG_DAYS` | Earliest day to reprocess in `--incremental`, counted back from today for late-arriving records (default: `5`) |
| `CATALOG_OUTPUT_PATH` | Where to write `feature_catalog.html` (default: `catalog_ui/feature_catalog.html`) |
