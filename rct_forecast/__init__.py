"""
RCT Revenue Forecasting Package — Snowflake Export subset
"""
from pkgutil import extend_path
__path__ = extend_path(__path__, __name__)

__version__ = "0.1.0"

from .config.config_manager import ConfigManager

try:
    from .snowflake_export import (
        SnowflakeExportConfig,
        export_forecast_mart,
        get_connection,
        append_monthly_predictions,
        append_daily_predictions,
        append_backtest_intramonth,
        append_metrics,
        generate_run_id,
    )
    EXPORT_AVAILABLE = True
except ImportError:
    EXPORT_AVAILABLE = False

__all__ = ["ConfigManager"]
if EXPORT_AVAILABLE:
    __all__ += [
        "SnowflakeExportConfig",
        "export_forecast_mart",
        "get_connection",
        "append_monthly_predictions",
        "append_daily_predictions",
        "append_backtest_intramonth",
        "append_metrics",
        "generate_run_id",
    ]
