#!/usr/bin/env python3
"""
Standalone Snowflake Export Script

Reads forecast prediction CSVs and writes them to the Snowflake forecast
development mart tables.

Usage
-----
# Export monthly predictions:
python run_snowflake_export.py --monthly results/predictions_20260303.csv

# Export monthly + daily predictions:
python run_snowflake_export.py --monthly results/predictions.csv --daily results/daily_predictions.csv

# Export with backtest and metrics files:
python run_snowflake_export.py \
  --monthly results/predictions.csv \
  --daily   results/daily_predictions.csv \
  --backtest results/backtest.csv \
  --metrics  results/metrics.json

# Test Snowflake connection only:
python run_snowflake_export.py --test-connection

# Dry run (validate config + files without writing):
python run_snowflake_export.py --monthly results/predictions.csv --dry-run
"""

import sys
import argparse
import json
import logging
from pathlib import Path
from datetime import datetime

project_root = Path(__file__).resolve().parent
sys.path.insert(0, str(project_root))

import pandas as pd

from rct_forecast.config.config_manager import ConfigManager
from rct_forecast.utils.logging_utils import setup_logging
from rct_forecast.snowflake_export import (
    SnowflakeExportConfig,
    export_forecast_mart,
    get_connection,
    generate_run_id,
    append_monthly_predictions,
    append_daily_predictions,
    append_backtest_intramonth,
    append_metrics,
    metrics_dict_to_df,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export forecast results to the Snowflake forecast mart."
    )
    parser.add_argument(
        "--config", type=str, default="config/default.yml",
        help="Path to YAML config file (default: config/default.yml)",
    )
    parser.add_argument(
        "--monthly", type=str, default=None,
        help="Path to monthly predictions CSV",
    )
    parser.add_argument(
        "--daily", type=str, default=None,
        help="Path to daily predictions CSV",
    )
    parser.add_argument(
        "--backtest", type=str, default=None,
        help="Path to backtest results CSV",
    )
    parser.add_argument(
        "--metrics", type=str, default=None,
        help="Path to metrics JSON file",
    )
    parser.add_argument(
        "--run-id", type=str, default=None, dest="run_id",
        help="Run ID to tag exported rows (auto-generated if omitted)",
    )
    parser.add_argument(
        "--test-connection", action="store_true", dest="test_connection",
        help="Test Snowflake connection and exit",
    )
    parser.add_argument(
        "--dry-run", action="store_true", dest="dry_run",
        help="Validate inputs without writing to Snowflake",
    )
    return parser.parse_args()


def load_csv_if_given(path: str | None, label: str, logger) -> pd.DataFrame | None:
    if path is None:
        return None
    p = Path(path)
    if not p.exists():
        logger.error("%s file not found: %s", label, p)
        return None
    df = pd.read_csv(p)
    logger.info("Loaded %s: %d rows from %s", label, len(df), p)
    return df


def main() -> int:
    args = parse_args()

    # ── Config ─────────────────────────────────────────────────────────────
    config = ConfigManager(config_path=args.config)
    logger = setup_logging(config)
    logger.info("Snowflake Export Script")
    logger.info("  Config : %s", args.config)

    export_cfg = SnowflakeExportConfig.from_config(config)

    # ── Test connection only ────────────────────────────────────────────────
    if args.test_connection:
        logger.info("Testing Snowflake connection...")
        try:
            conn = get_connection(export_cfg)
            conn.close()
            logger.info("Connection successful.")
        except Exception as exc:
            logger.error("Connection failed: %s", exc)
            return 1
        return 0

    # ── Load input files ────────────────────────────────────────────────────
    monthly_df  = load_csv_if_given(args.monthly,  "monthly predictions",  logger)
    daily_df    = load_csv_if_given(args.daily,    "daily predictions",    logger)
    backtest_df = load_csv_if_given(args.backtest, "backtest results",     logger)

    metrics_dict: dict | None = None
    if args.metrics:
        metrics_path = Path(args.metrics)
        if not metrics_path.exists():
            logger.error("Metrics file not found: %s", metrics_path)
            return 1
        with open(metrics_path) as f:
            metrics_dict = json.load(f)
        logger.info("Loaded metrics: %s", metrics_path)

    if not any([monthly_df is not None, daily_df is not None,
                backtest_df is not None, metrics_dict is not None]):
        logger.error("No input files provided. Use --monthly, --daily, --backtest, or --metrics.")
        return 1

    # ── Dry run ─────────────────────────────────────────────────────────────
    if args.dry_run:
        logger.info("DRY RUN — skipping Snowflake writes.")
        if monthly_df  is not None: logger.info("  Monthly  : %d rows", len(monthly_df))
        if daily_df    is not None: logger.info("  Daily    : %d rows", len(daily_df))
        if backtest_df is not None: logger.info("  Backtest : %d rows", len(backtest_df))
        if metrics_dict is not None: logger.info("  Metrics  : %d keys", len(metrics_dict))
        return 0

    # ── Export ──────────────────────────────────────────────────────────────
    run_id = args.run_id or generate_run_id()
    logger.info("Run ID: %s", run_id)

    try:
        conn = get_connection(export_cfg)
    except Exception as exc:
        logger.error("Failed to connect to Snowflake: %s", exc)
        return 1

    exit_code = 0
    try:
        created_at = datetime.utcnow()

        if monthly_df is not None and export_cfg.write_monthly_predictions:
            append_monthly_predictions(conn, monthly_df, export_cfg, run_id=run_id, created_at=created_at)
            logger.info("Monthly predictions exported.")

        if daily_df is not None and export_cfg.write_daily_predictions:
            append_daily_predictions(conn, daily_df, export_cfg, run_id=run_id, created_at=created_at)
            logger.info("Daily predictions exported.")

        if backtest_df is not None and export_cfg.write_backtests:
            append_backtest_intramonth(conn, backtest_df, export_cfg, run_id=run_id, created_at=created_at)
            logger.info("Backtest results exported.")

        if metrics_dict is not None and export_cfg.write_metrics:
            metrics_df = metrics_dict_to_df(metrics_dict, run_id=run_id, created_at=created_at)
            append_metrics(conn, metrics_df, export_cfg)
            logger.info("Metrics exported.")

    except Exception as exc:
        logger.error("Export failed: %s", exc, exc_info=True)
        if export_cfg.fail_on_export_error:
            exit_code = 1
    finally:
        conn.close()

    if exit_code == 0:
        logger.info("Snowflake export complete.")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
