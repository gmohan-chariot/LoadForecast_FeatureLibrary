/*
Add load_profile to the online feature-store key.

Run this before syncing profile-grain feature data. Existing online rows are
kept under load_profile = 'UNKNOWN' and will age out through the normal rolling
window purge after the next syncs.
*/

IF COL_LENGTH('ml.features_online', 'load_profile') IS NULL
BEGIN
    ALTER TABLE ml.features_online ADD load_profile NVARCHAR(32) NULL;
END;
GO

UPDATE ml.features_online
SET load_profile = 'UNKNOWN'
WHERE load_profile IS NULL;
GO

ALTER TABLE ml.features_online ALTER COLUMN load_profile NVARCHAR(32) NOT NULL;
GO

DECLARE @pk_name SYSNAME;

SELECT @pk_name = kc.name
FROM sys.key_constraints kc
WHERE kc.parent_object_id = OBJECT_ID('ml.features_online')
  AND kc.[type] = 'PK';

IF @pk_name IS NOT NULL
BEGIN
    DECLARE @drop_pk NVARCHAR(MAX) =
        N'ALTER TABLE ml.features_online DROP CONSTRAINT ' + QUOTENAME(@pk_name) + N';';
    EXEC sp_executesql @drop_pk;
END;
GO

ALTER TABLE ml.features_online
ADD CONSTRAINT pk_features_online
PRIMARY KEY CLUSTERED (load_profile, weather_zone, obs_ts);
GO

IF EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_features_online_ts' AND object_id = OBJECT_ID('ml.features_online'))
    DROP INDEX ix_features_online_ts ON ml.features_online;
GO

CREATE NONCLUSTERED INDEX ix_features_online_ts
ON ml.features_online (obs_ts DESC)
INCLUDE (load_profile, weather_zone);
GO

UPDATE ml.feature_set_registry
SET index_columns = 'load_profile, weather_zone, obs_ts'
WHERE index_columns = 'weather_zone, obs_ts';
GO

IF OBJECT_ID('ml.load_forecast_output', 'U') IS NOT NULL
   AND COL_LENGTH('ml.load_forecast_output', 'load_profile') IS NULL
BEGIN
    ALTER TABLE ml.load_forecast_output ADD load_profile NVARCHAR(32) NULL;
END;
GO

IF OBJECT_ID('ml.load_forecast_output', 'U') IS NOT NULL
BEGIN
    EXEC(N'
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
');
END;
GO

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
END;
GO
