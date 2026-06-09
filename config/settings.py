"""
config/settings.py
------------------
Central configuration for the Load Forecasting Feature Store.
All values are read from environment variables with safe defaults.

Set these in your shell, .env file, or Azure App Service / ADF parameters:

    export SQL_SERVER=myserver.database.windows.net
    export SQL_DATABASE=mydb
    export ADLS_ACCOUNT_NAME=myadlsaccount
    export ADLS_ACCOUNT_KEY=<key>          # or use managed identity
    export USE_MANAGED_IDENTITY=true        # set to skip key/SAS auth
    export CATALOG_OUTPUT_PATH=/mnt/shared/feature_catalog.html
"""

from __future__ import annotations
import os
from dataclasses import dataclass, field
from dotenv import load_dotenv
load_dotenv() 

@dataclass
class SQLConfig:
    server:    str = field(default_factory=lambda: os.environ.get("SQL_SERVER",   "your-server.database.windows.net"))
    database:  str = field(default_factory=lambda: os.environ.get("SQL_DATABASE", "your-database"))
    username:  str = field(default_factory=lambda: os.environ.get("SQL_USERNAME", ""))
    password:  str = field(default_factory=lambda: os.environ.get("SQL_PASSWORD", ""))
    use_managed_identity: bool = field(
        default_factory=lambda: os.environ.get("USE_MANAGED_IDENTITY", "false").lower() == "true"
    )
    driver:    str = "ODBC Driver 18 for SQL Server"

    @property
    def connection_string(self) -> str:
        base = f"DRIVER={{{self.driver}}};SERVER={self.server};DATABASE={self.database};"
        if self.use_managed_identity:
            return base + "Authentication=ActiveDirectoryMsi;"
        if self.username:
            return base + f"UID={self.username};PWD={self.password};"
        return base + "Authentication=ActiveDirectoryDefault;"


@dataclass
class ADLSConfig:
    account_name:         str  = field(default_factory=lambda: os.environ.get("ADLS_ACCOUNT_NAME", "your-adls-account"))
    account_key:          str  = field(default_factory=lambda: os.environ.get("ADLS_ACCOUNT_KEY",  ""))
    sas_token:            str  = field(default_factory=lambda: os.environ.get("ADLS_SAS_TOKEN",    ""))
    use_managed_identity: bool = field(
        default_factory=lambda: os.environ.get("USE_MANAGED_IDENTITY", "false").lower() == "true"
    )
    container:            str  = "features"   # ADLS container name

    @property
    def account_url(self) -> str:
        return f"https://{self.account_name}.dfs.core.windows.net"


@dataclass
class SchemaConfig:
    """Azure SQL schema / table names used across the project."""
    raw_meter_table:       str = field(default_factory=lambda: os.environ.get("RAW_METER_TABLE", "ce_st_lf.main_cleaned_data_tbl"))
    raw_weather_table:     str = field(default_factory=lambda: os.environ.get("RAW_WEATHER_TABLE", "wsi.WSI_HISTORICAL_WEATHER_ACTUALS"))
    raw_weather_forecast_table: str = field(default_factory=lambda: os.environ.get("RAW_WEATHER_FORECAST_TABLE", "wsi.WSI_HISTORICAL_WEATHER_FORECAST"))
    weather_station_mapping_table: str = field(default_factory=lambda: os.environ.get("WEATHER_STATION_MAPPING_TABLE", "wsi.WEATHER_STATION_MAPPING"))
    nearest_weather_station_mapping_table: str = field(default_factory=lambda: os.environ.get("NEAREST_WEATHER_STATION_MAPPING_TABLE", "chariot.Nearest_Weather_Station_Mapping"))
    #raw_premises_table:    str = field(default_factory=lambda: os.environ.get("RAW_PREMISES_TABLE", "ce_st_lf.ce_innowatts_history"))
    feature_registry:      str = field(default_factory=lambda: os.environ.get("FEATURE_REGISTRY_TABLE", "ml.feature_registry"))
    materialisation_log:   str = field(default_factory=lambda: os.environ.get("MATERIALISATION_LOG_TABLE", "ml.materialisation_log"))
    features_online:       str = field(default_factory=lambda: os.environ.get("FEATURES_ONLINE_TABLE", "ml.features_online"))


@dataclass
class PipelineConfig:
    """Pipeline execution settings."""
    refresh_cron:     str = "0 2 * * *"   # 02:00 UTC daily
    online_window_h:  int = 24 * 21        # 3 weeks of hourly data in online store
    meter_data_lag_days: int = field(
        default_factory=lambda: int(os.environ.get("METER_DATA_LAG_DAYS", "3"))
    )
    meter_data_max_lag_days: int = field(
        default_factory=lambda: int(os.environ.get("METER_DATA_MAX_LAG_DAYS", "5"))
    )
    ffill_weather_h:  int = 2              # max forward-fill hours for weather
    ffill_meter_h:    int = 1              # max forward-fill hours for meters
    ma_window:        int = 168            # 7-day MA window for WA weights (hours)


@dataclass
class Settings:
    sql:      SQLConfig      = field(default_factory=SQLConfig)
    adls:     ADLSConfig     = field(default_factory=ADLSConfig)
    schema:   SchemaConfig   = field(default_factory=SchemaConfig)
    pipeline: PipelineConfig = field(default_factory=PipelineConfig)

    def validate(self):
        errors = []
        if "your-server" in self.sql.server:
            errors.append("SQL_SERVER not configured")
        if "your-adls" in self.adls.account_name:
            errors.append("ADLS_ACCOUNT_NAME not configured")
        if not self.adls.use_managed_identity and not self.adls.account_key and not self.adls.sas_token:
            errors.append("ADLS credentials not set (key, SAS, or managed identity required)")
        if errors:
            raise EnvironmentError("Settings validation failed:\n  " + "\n  ".join(errors))


# ---------------------------------------------------------------------------
# Module-level singleton — import this everywhere
# ---------------------------------------------------------------------------
settings = Settings()

# ---------------------------------------------------------------------------
# Catalog output path
# Override via CATALOG_OUTPUT_PATH env var to write to a shared location.
# None  → writes to catalog_ui/feature_catalog.html (project folder)
# ---------------------------------------------------------------------------
CATALOG_OUTPUT_PATH = os.environ.get("CATALOG_OUTPUT_PATH", None)
