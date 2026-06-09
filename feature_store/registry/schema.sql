-- feature_store/registry/schema.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Azure SQL DDL for the feature store registry tables.
-- Run once on Day 0 to initialise the ml.* schema.
--
-- DESIGN: two-table registry
--   ml.feature_set_registry   one row per FEATURE SET  (12 rows)
--                              holds: load_profile, adls_path, schedule, status
--   ml.feature_registry        one row per FEATURE      (96 rows)
--                              holds: name, category, dtype, description
--
-- WHY TWO TABLES?
--   load_profile, adls_path, grain, refresh_schedule, materialisation_status
--   and last_materialised are properties of the FEATURE SET, not the individual
--   feature. Storing them on every feature row was redundant and could cause
--   inconsistency. The split makes the model clean:
--     feature_set_registry  = "what sets exist and what is their health?"
--     feature_registry      = "what features exist within each set?"
--
-- OTHER TABLES:
--   ml.materialisation_log   audit trail of every daily pipeline run
--   ml.features_online       48-hour rolling window — read by Vue.ai + DS
-- ─────────────────────────────────────────────────────────────────────────────

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ml')
    EXEC('CREATE SCHEMA ml');
GO

-- ── 1. Feature Set Registry ───────────────────────────────────────────────
-- One row per feature set (12 rows total).
-- Seeded by seed_registry.py from config/feature_sets.yaml.
-- materialisation_status and last_materialised updated daily by
-- log_materialisation() inside run_all.py after each pipeline step.
IF OBJECT_ID('ml.feature_set_registry', 'U') IS NULL
CREATE TABLE ml.feature_set_registry (
    feature_set            NVARCHAR(128)  NOT NULL,
    version                INT            NOT NULL DEFAULT 1,
    load_profile           NVARCHAR(32)   NOT NULL,  -- 'WR/BUS' | 'PV' | 'WR/BUS/PV'
    source_layer           NVARCHAR(32)   NOT NULL,  -- 'curated'|'consumption'|'derived'
    source_tables          NVARCHAR(512)  NULL,       -- comma-separated
    adls_path              NVARCHAR(512)  NULL,       -- 'consumption/weather_weighted_wr_bus'
    index_columns          NVARCHAR(256)  NOT NULL,   -- 'load_profile, weather_zone, obs_ts'
    pipeline_script        NVARCHAR(256)  NULL,       -- relative path to .py file
    refresh_schedule       NVARCHAR(64)   NULL,       -- cron: '0 2 * * *'
    grain                  NVARCHAR(32)   NOT NULL DEFAULT 'hourly',
    notes                  NVARCHAR(2048) NULL,
    materialisation_status NVARCHAR(32)   NOT NULL DEFAULT 'PENDING',
    last_materialised      DATETIME2      NULL,
    rows_last_written      INT            NULL,
    is_active              BIT            NOT NULL DEFAULT 1,
    valid_from             DATETIME2      NOT NULL DEFAULT GETUTCDATE(),
    CONSTRAINT pk_feature_set_registry PRIMARY KEY (feature_set, version)
);
GO

-- ── 2. Feature Registry ───────────────────────────────────────────────────
-- One row per individual feature (96 rows total).
-- Feature-level properties only — no set-level metadata repeated here.
-- Seeded by seed_registry.py from config/feature_sets.yaml.
IF OBJECT_ID('ml.feature_registry', 'U') IS NULL
CREATE TABLE ml.feature_registry (
    feature_id    INT IDENTITY(1,1) PRIMARY KEY,
    feature_name  NVARCHAR(128)  NOT NULL,
    feature_set   NVARCHAR(128)  NOT NULL,
    version       INT            NOT NULL DEFAULT 1,
    category      NVARCHAR(64)   NOT NULL,   -- 'Weather Weighting'|'Cyclic Features' etc
    dtype         NVARCHAR(32)   NOT NULL,   -- 'float' | 'int' | 'bool'
    unit          NVARCHAR(32)   NULL,       -- degrees F | kWh | fraction etc
    nullable      BIT            NOT NULL DEFAULT 1,
    description   NVARCHAR(1024) NULL,
    tags          NVARCHAR(512)  NULL,       -- comma-separated
    is_active     BIT            NOT NULL DEFAULT 1,
    CONSTRAINT uq_feature UNIQUE (feature_name, feature_set, version),
    CONSTRAINT fk_feature_to_set FOREIGN KEY (feature_set, version)
        REFERENCES ml.feature_set_registry (feature_set, version)
);
GO

-- ── 3. Materialisation Log ────────────────────────────────────────────────
-- Audit trail — one row per feature set per run_all.py execution.
-- log_materialisation() writes here AND updates
-- ml.feature_set_registry.materialisation_status + last_materialised.
IF OBJECT_ID('ml.materialisation_log', 'U') IS NULL
CREATE TABLE ml.materialisation_log (
    log_id           INT IDENTITY(1,1) PRIMARY KEY,
    feature_set      NVARCHAR(128) NOT NULL,
    run_status       NVARCHAR(32)  NOT NULL,   -- 'SUCCESS' | 'FAILED' | 'DRY_RUN'
    triggered_by     NVARCHAR(64)  NOT NULL DEFAULT 'manual',
    run_start        DATETIME2     NOT NULL DEFAULT GETUTCDATE(),
    run_end          DATETIME2     NULL,
    duration_seconds FLOAT         NULL,
    rows_written     INT           NULL,
    error_message    NVARCHAR(MAX) NULL
);
GO

-- ── 4. Online Feature Store ───────────────────────────────────────────────
-- Wide denormalised table: one row per (load_profile, weather_zone, obs_ts).
-- 48-hour rolling window. Updated daily by sync_to_sql.py via MERGE.
-- Old rows purged after each sync.
--
-- Read directly by:
--   Vue.ai  → via ml.usp_get_features_for_inference stored procedure
--   DS      → via pyodbc / SQLAlchemy / Azure Data Studio
-- No feature_store package required for either.
--
-- Adding new features: run migrate_online_store.py which ALTER TABLEs
-- any columns declared in feature_sets.yaml that are missing here.
-- ─────────────────────────────────────────────────────────────────────────
IF OBJECT_ID('ml.features_online', 'U') IS NULL
CREATE TABLE ml.features_online (
    load_profile          NVARCHAR(32)  NOT NULL,
    weather_zone          NVARCHAR(64)  NOT NULL,
    obs_ts                DATETIME2     NOT NULL,

    -- Weather Weighting (WR/BUS)
    WA_Temp               FLOAT NULL,
    WA_Dew_Point          FLOAT NULL,
    WA_Wind_Chill         FLOAT NULL,
    WA_Heat_Index         FLOAT NULL,
    WA_Wind_Speed         FLOAT NULL,
    WA_Wind_Dir           FLOAT NULL,
    WA_RH                 FLOAT NULL,
    WA_Cloud_Cover        FLOAT NULL,
    WA_Precip             FLOAT NULL,

    -- Weather Weighting (PV)
    WA_Clear_Sky_GHI      FLOAT NULL,
    WA_Cloudy_Sky_GHI     FLOAT NULL,

    -- Cyclic features (WR/BUS/PV)
    HE_sin                FLOAT NULL,
    HE_cos                FLOAT NULL,
    Weekday_sin           FLOAT NULL,
    Weekday_cos           FLOAT NULL,
    Month_sin             FLOAT NULL,
    Month_cos             FLOAT NULL,
    DOY_sin               FLOAT NULL,
    DOY_cos               FLOAT NULL,
    WOY_sin               FLOAT NULL,
    WOY_cos               FLOAT NULL,
    DOM_sin               FLOAT NULL,
    DOM_cos               FLOAT NULL,

    -- Calendar features (WR/BUS/PV)
    Is_Winter             TINYINT NULL,
    Is_Summer             TINYINT NULL,
    Is_Fall               TINYINT NULL,
    Is_Spring             TINYINT NULL,
    Is_Weekend            TINYINT NULL,
    NERC_Holidays         TINYINT NULL,
    National_Holidays     TINYINT NULL,
    State_Holidays        TINYINT NULL,
    Optional_Holidays     TINYINT NULL,

    -- Load lags (PV)
    lag_1                 FLOAT NULL,
    lag_2                 FLOAT NULL,
    lag_6                 FLOAT NULL,
    lag_24                FLOAT NULL,

    -- Temperature lags (WR/BUS)
    WA_Temp_lag_1h        FLOAT NULL,
    WA_Temp_lag_2h        FLOAT NULL,
    WA_Temp_lag_3h        FLOAT NULL,
    WA_Temp_lag_4h        FLOAT NULL,
    WA_Temp_lag_5h        FLOAT NULL,
    WA_Temp_lag_6h        FLOAT NULL,
    WA_Wind_Chill_lag_1h  FLOAT NULL,
    WA_Wind_Chill_lag_2h  FLOAT NULL,
    WA_Wind_Chill_lag_3h  FLOAT NULL,
    WA_Wind_Chill_lag_4h  FLOAT NULL,
    WA_Wind_Chill_lag_5h  FLOAT NULL,
    WA_Wind_Chill_lag_6h  FLOAT NULL,
    WA_Heat_Index_lag_1h  FLOAT NULL,
    WA_Heat_Index_lag_2h  FLOAT NULL,
    WA_Heat_Index_lag_3h  FLOAT NULL,
    WA_Heat_Index_lag_4h  FLOAT NULL,
    WA_Heat_Index_lag_5h  FLOAT NULL,
    WA_Heat_Index_lag_6h  FLOAT NULL,

    -- Temperature moving averages (WR)
    WA_Temp_4h_mva        FLOAT NULL,
    WA_Temp_6h_mva        FLOAT NULL,
    WA_Temp_8h_mva        FLOAT NULL,
    WA_Temp_12h_mva       FLOAT NULL,
    WA_Temp_24h_mva       FLOAT NULL,
    WA_Temp_48h_mva       FLOAT NULL,
    WA_Wind_Speed_4h_mva  FLOAT NULL,
    WA_Wind_Speed_6h_mva  FLOAT NULL,
    WA_Wind_Speed_8h_mva  FLOAT NULL,
    WA_Wind_Speed_12h_mva FLOAT NULL,
    WA_Wind_Speed_24h_mva FLOAT NULL,
    WA_Wind_Speed_48h_mva FLOAT NULL,

    -- Temperature moving averages (BUS)
    WA_Temp_3h_mva        FLOAT NULL,
    WA_Wind_Chill_3h_mva  FLOAT NULL,
    WA_Heat_Index_3h_mva  FLOAT NULL,

    -- Thermal stress (BUS)
    HDD                   FLOAT NULL,
    CDD                   FLOAT NULL,

    -- Non-linear weather (WR/BUS)
    Temp_Squared          FLOAT NULL,
    Temp_Interaction_Sin  FLOAT NULL,
    Temp_Interaction_Cos  FLOAT NULL,

    -- Delayed MVA (PV)
    WA_Temp_ma4_delay2           FLOAT NULL,
    WA_Dew_Point_ma4_delay2      FLOAT NULL,
    WA_Heat_Index_ma4_delay2     FLOAT NULL,
    WA_Wind_Chill_ma4_delay2     FLOAT NULL,
    WA_Precip_ma4_delay2         FLOAT NULL,
    WA_Cloud_Cover_ma4_delay2    FLOAT NULL,
    WA_RH_ma4_delay2             FLOAT NULL,
    WA_Wind_Dir_ma4_delay2       FLOAT NULL,
    WA_Wind_Speed_ma4_delay2     FLOAT NULL,
    WA_Cloudy_Sky_GHI_ma4_delay2 FLOAT NULL,
    WA_Clear_Sky_GHI_ma4_delay2  FLOAT NULL,

    -- Growth tracking (WR/BUS)
    hours_since_epoch     INT   NULL,
    Active_premises       INT   NULL,

    synced_at             DATETIME2 NOT NULL DEFAULT GETUTCDATE(),

    CONSTRAINT pk_features_online PRIMARY KEY CLUSTERED (load_profile, weather_zone, obs_ts)
);
GO

-- Fast obs_ts range scans — Vue.ai inference pattern
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_features_online_ts')
    CREATE NONCLUSTERED INDEX ix_features_online_ts
    ON ml.features_online (obs_ts DESC)
    INCLUDE (load_profile, weather_zone);
GO

-- ── View: full feature catalog (joins both registry tables) ───────────────
-- Used by generate_catalog.py. Provides a single flat view over
-- feature-level and feature-set-level metadata without duplication.
CREATE OR ALTER VIEW ml.vw_feature_catalog AS
SELECT
    r.feature_name,
    r.feature_set,
    r.version,
    r.category,
    r.dtype,
    r.unit,
    r.nullable,
    r.description,
    r.tags,
    -- Feature-set properties (resolved by JOIN — not duplicated on each feature row)
    s.load_profile,
    s.source_layer,
    s.source_tables,
    s.adls_path,
    s.index_columns,
    s.pipeline_script,
    s.refresh_schedule,
    s.grain,
    s.notes,
    s.materialisation_status,
    s.last_materialised,
    s.rows_last_written
FROM  ml.feature_registry      r
JOIN  ml.feature_set_registry  s
   ON r.feature_set = s.feature_set
  AND r.version     = s.version
WHERE r.is_active = 1
  AND s.is_active = 1;
GO

-- ── View: Power BI / reporting ────────────────────────────────────────────
CREATE OR ALTER VIEW ml.vw_forecast_dashboard AS
SELECT
    f.load_profile,
    f.weather_zone,
    f.obs_ts,
    f.WA_Temp,
    f.WA_Wind_Chill,
    f.HDD,
    f.CDD,
    f.Is_Weekend,
    f.NERC_Holidays,
    f.Is_Summer,
    f.Is_Winter,
    f.Active_premises,
    f.hours_since_epoch,
    p.forecast_kwh,
    p.scored_at
FROM  ml.features_online           f
LEFT JOIN ml.load_forecast_output  p
       ON f.load_profile = p.load_profile
      AND f.weather_zone = p.weather_zone
      AND f.obs_ts       = p.obs_ts;
GO

-- ── Stored procedure: Vue.ai SP trigger ──────────────────────────────────
-- Vue.ai's SP trigger calls this to pull feature data for inference.
-- @weather_zone NULL = all zones, @forecast_ts NULL = latest available.
CREATE OR ALTER PROCEDURE ml.usp_get_features_for_inference
    @weather_zone  NVARCHAR(64) = NULL,
    @forecast_ts   DATETIME2    = NULL,
    @load_profile  NVARCHAR(32) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @ts DATETIME2 = ISNULL(@forecast_ts,
        (SELECT MAX(obs_ts) FROM ml.features_online));
    SELECT
        f.load_profile, f.weather_zone, f.obs_ts,
        f.WA_Temp, f.WA_Dew_Point, f.WA_Wind_Chill, f.WA_Heat_Index,
        f.WA_Wind_Speed, f.WA_Wind_Dir, f.WA_RH, f.WA_Cloud_Cover, f.WA_Precip,
        f.WA_Clear_Sky_GHI, f.WA_Cloudy_Sky_GHI,
        f.HE_sin, f.HE_cos, f.Weekday_sin, f.Weekday_cos,
        f.Month_sin, f.Month_cos, f.DOY_sin, f.DOY_cos,
        f.Is_Winter, f.Is_Summer, f.Is_Fall, f.Is_Spring,
        f.Is_Weekend, f.NERC_Holidays, f.National_Holidays,
        f.State_Holidays, f.Optional_Holidays,
        f.lag_1, f.lag_2, f.lag_6, f.lag_24,
        f.WA_Temp_lag_1h, f.WA_Temp_lag_2h, f.WA_Temp_lag_3h,
        f.WA_Temp_lag_4h, f.WA_Temp_lag_5h, f.WA_Temp_lag_6h,
        f.WA_Wind_Chill_lag_1h, f.WA_Wind_Chill_lag_2h, f.WA_Wind_Chill_lag_3h,
        f.WA_Heat_Index_lag_1h, f.WA_Heat_Index_lag_2h, f.WA_Heat_Index_lag_3h,
        f.WA_Temp_4h_mva, f.WA_Temp_6h_mva, f.WA_Temp_12h_mva, f.WA_Temp_24h_mva,
        f.WA_Wind_Speed_4h_mva, f.WA_Wind_Speed_12h_mva, f.WA_Wind_Speed_24h_mva,
        f.WA_Temp_3h_mva, f.WA_Wind_Chill_3h_mva, f.WA_Heat_Index_3h_mva,
        f.HDD, f.CDD,
        f.Temp_Squared, f.Temp_Interaction_Sin, f.Temp_Interaction_Cos,
        f.WA_Temp_ma4_delay2, f.WA_Clear_Sky_GHI_ma4_delay2,
        f.WA_Cloudy_Sky_GHI_ma4_delay2, f.WA_Cloud_Cover_ma4_delay2,
        f.hours_since_epoch, f.Active_premises,
        f.synced_at
    FROM   ml.features_online f
    WHERE  f.obs_ts = @ts
      AND  (@load_profile IS NULL OR f.load_profile = @load_profile)
      AND  (@weather_zone IS NULL OR f.weather_zone = @weather_zone)
    ORDER  BY f.load_profile, f.weather_zone;
END
GO

-- ── View: freshness check for Vue.ai ────────────────────────────────────
CREATE OR ALTER VIEW ml.vw_feature_freshness AS
SELECT
    MAX(obs_ts)                                       AS latest_obs_ts,
    DATEDIFF(hour, MAX(obs_ts), GETUTCDATE())         AS hours_since_last_sync,
    CASE WHEN DATEDIFF(hour, MAX(obs_ts), GETUTCDATE()) > 26
         THEN 'STALE' ELSE 'FRESH' END                AS freshness_status,
    COUNT(*)                                          AS total_rows
FROM ml.features_online;
GO
