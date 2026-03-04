"""
Snowflake Forecast Mart Exporter.

Append-only writer for forecast development mart tables in
``DB_BI_P_SANDBOX.SANDBOX``.  All public functions are thin wrappers around
``snowflake.connector.pandas_tools.write_pandas()`` so bulk loads are fast
and type-safe.

Feature-flag gating
-------------------
Nothing writes unless **all three** of these config flags are ``true``:

1. ``forecast_mart.enabled``
2. ``forecast_mart.export_to_snowflake``
3. ``snowflake_export.enabled``

If credentials are missing or a write fails, the default behaviour is to
log a warning and continue (``fail_on_export_error: false``).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from uuid import uuid4

import pandas as pd

logger = logging.getLogger(__name__)

# Connection retry defaults
_SF_CONNECT_RETRIES = 3
_SF_CONNECT_BACKOFF_BASE = 0.5  # initial sleep in seconds, will double each retry

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class SnowflakeExportConfig:
    """Mirrors the ``snowflake_export`` + ``forecast_mart`` YAML blocks."""

    # Master switches
    mart_enabled: bool = False
    export_to_snowflake: bool = False
    sf_export_enabled: bool = False

    # Per-table flags
    write_monthly_predictions: bool = True
    write_daily_predictions: bool = True
    write_backtests: bool = True
    write_metrics: bool = True
    provision_objects: bool = False
    fail_on_export_error: bool = False

    # Connection
    database: str = "DB_BI_P_SANDBOX"
    schema: str = "SANDBOX"
    role: str = "SNFL_PRD_BI_POWERUSER_FR"
    warehouse: str = "BI_P_QRY_FIN_OPT_WH"
    account_env: str = "SNOWFLAKE_ACCOUNT"
    user_env: str = "SNOWFLAKE_USER"
    password_env: str = "SNOWFLAKE_PASSWORD"
    token_env: str = "SNOWFLAKE_TOKEN"

    @classmethod
    def from_config(cls, config) -> "SnowflakeExportConfig":
        """Build from a ``ConfigManager`` instance."""
        mart = config.get("forecast_mart", {}) or {}
        exp = config.get("snowflake_export", {}) or {}
        defaults = cls()
        return cls(
            mart_enabled=bool(mart.get("enabled", defaults.mart_enabled)),
            export_to_snowflake=bool(
                mart.get("export_to_snowflake", defaults.export_to_snowflake)
            ),
            sf_export_enabled=bool(exp.get("enabled", defaults.sf_export_enabled)),
            write_monthly_predictions=bool(
                mart.get("write_monthly_predictions", defaults.write_monthly_predictions)
            ),
            write_daily_predictions=bool(
                mart.get("write_daily_predictions", defaults.write_daily_predictions)
            ),
            write_backtests=bool(mart.get("write_backtests", defaults.write_backtests)),
            write_metrics=bool(mart.get("write_metrics", defaults.write_metrics)),
            provision_objects=bool(
                mart.get("provision_objects", defaults.provision_objects)
            ),
            fail_on_export_error=bool(
                mart.get("fail_on_export_error", defaults.fail_on_export_error)
            ),
            database=exp.get("database", defaults.database),
            schema=exp.get("schema", defaults.schema),
            role=exp.get("role", defaults.role),
            warehouse=exp.get("warehouse", defaults.warehouse),
            account_env=exp.get("account_env", defaults.account_env),
            user_env=exp.get("user_env", defaults.user_env),
            password_env=exp.get("password_env", defaults.password_env),
            token_env=exp.get("token_env", defaults.token_env),
        )

    @property
    def is_export_enabled(self) -> bool:
        """All three flags must be on."""
        return self.mart_enabled and self.export_to_snowflake and self.sf_export_enabled


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def generate_run_id() -> str:
    """Return a new UUID4 run identifier."""
    return str(uuid4())


def get_code_sha() -> str:
    """Return the current git HEAD SHA, or 'unknown' if unavailable."""
    try:
        sha = (
            subprocess.check_output(
                ["git", "rev-parse", "HEAD"],
                stderr=subprocess.DEVNULL,
                timeout=5,
            )
            .decode()
            .strip()
        )
        return sha
    except Exception:
        return "unknown"


def get_config_hash(config) -> str:
    """
    Return a short SHA-256 hash of the serialised config dict.
    Useful for detecting config drift between runs.
    """
    try:
        raw = json.dumps(config.config if hasattr(config, "config") else {}, sort_keys=True, default=str)
        return hashlib.sha256(raw.encode()).hexdigest()[:16]
    except Exception:
        return "unknown"


# ---------------------------------------------------------------------------
# Timestamp formatting
# ---------------------------------------------------------------------------

CREATED_AT_FMT = "%Y-%m-%d %H:%M:%S.%f"
"""Strftime format for CREATED_AT values sent to Snowflake TIMESTAMP_NTZ."""


def format_created_at(dt: datetime) -> str:
    """Format *dt* as a string that Snowflake ``TO_TIMESTAMP_NTZ`` can parse."""
    return dt.strftime(CREATED_AT_FMT)


def _now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------------------
# Config redaction
# ---------------------------------------------------------------------------

_REDACT_KEYS = frozenset({
    "password", "token", "private_key", "private_key_path",
    "private_key_passphrase", "authenticator",
})


def redact_config(cfg: Optional[Dict]) -> Dict:
    """Return a deep copy of *cfg* with sensitive keys replaced by ``"***"``.

    The function walks the entire dict tree so credentials nested at any
    depth are scrubbed, not just those inside known top-level sections.
    """
    if not cfg:
        return {}

    import copy
    out = copy.deepcopy(cfg)
    _scrub(out)
    return out


def _scrub(obj):
    """Recursively replace sensitive values in *obj* in-place."""
    if isinstance(obj, dict):
        for key in list(obj.keys()):
            # Strip common suffixes before matching
            normalised = key.lower().rstrip("_").removesuffix("env").rstrip("_")
            if normalised in _REDACT_KEYS or key.lower() in _REDACT_KEYS:
                obj[key] = "***"
            else:
                _scrub(obj[key])
    elif isinstance(obj, list):
        for item in obj:
            _scrub(item)


def _handle_export_error(
    exc: Exception,
    cfg: Optional[SnowflakeExportConfig],
    context: Optional[str] = None,
) -> bool:
    """
    Centralised export error handling.

    - Logs the exception (with traceback).
    - If cfg.fail_on_export_error is True, re-raises the exception.
    - Otherwise returns False to indicate the caller should continue.
    """
    ctx = f" ({context})" if context else ""
    logger.error("Export error%s: %s", ctx, exc, exc_info=True)
    if cfg and getattr(cfg, "fail_on_export_error", False):
        raise exc
    return False


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

def get_connection(cfg: SnowflakeExportConfig):
    """
    Open a Snowflake connection using env-var credentials.

        - Adds a small retry/backoff loop to tolerate transient failures.
        - Logs the chosen auth method at debug level (no secrets).
        - Returns None if credentials are missing or final connect fails.
    """
    try:
        import snowflake.connector  # type: ignore
    except ImportError:
        logger.warning("snowflake-connector-python not installed; export skipped.")
        return None

    account = os.environ.get(cfg.account_env, "")
    user = os.environ.get(cfg.user_env, "")
    password = os.environ.get(cfg.password_env, "")
    token = os.environ.get(cfg.token_env, "")

    if not account or not user:
        logger.warning(
            "Snowflake credentials missing (%s / %s not set); export skipped.",
            cfg.account_env,
            cfg.user_env,
        )
        return None

    connect_kwargs: Dict[str, Any] = {
        "account": account,
        "user": user,
        "database": cfg.database,
        "schema": cfg.schema,
        "role": cfg.role,
        "warehouse": cfg.warehouse,
    }

    # Decide auth method (for debug) without logging secrets
    if token:
        auth_method = "oauth"
        connect_kwargs["token"] = token
        connect_kwargs["authenticator"] = "oauth"
    elif password:
        auth_method = "password"
        connect_kwargs["password"] = password
    else:
        auth_method = "externalbrowser"
        connect_kwargs["authenticator"] = "externalbrowser"

    logger.debug(
        "Snowflake connection prepared (auth_method=%s, db=%s, schema=%s, role=%s, wh=%s)",
        auth_method,
        cfg.database,
        cfg.schema,
        cfg.role,
        cfg.warehouse,
    )

    # Retry loop with exponential backoff
    attempts = _SF_CONNECT_RETRIES
    delay = _SF_CONNECT_BACKOFF_BASE
    last_exc: Optional[Exception] = None
    for attempt in range(1, attempts + 1):
        try:
            conn = snowflake.connector.connect(**connect_kwargs)
            logger.info(
                "Snowflake export connection opened (db=%s schema=%s role=%s wh=%s) on attempt %d",
                cfg.database,
                cfg.schema,
                cfg.role,
                cfg.warehouse,
                attempt,
            )
            return conn
        except Exception as exc:
            last_exc = exc
            logger.warning(
                "Snowflake connect attempt %d/%d failed: %s", attempt, attempts, exc
            )
            if attempt < attempts:
                logger.debug("Sleeping %.1fs before retrying Snowflake connect...", delay)
                time.sleep(delay)
                delay *= 2
    logger.warning("Failed to connect to Snowflake for export after %d attempts: %s", attempts, last_exc)
    return None


# ---------------------------------------------------------------------------
# DDL provisioning (guarded by feature flag)
# ---------------------------------------------------------------------------

def provision_objects(cfg: SnowflakeExportConfig, conn) -> None:
    """
    Run ``sql/forecast_mart/ddl.sql`` then ``views.sql`` if
    ``forecast_mart.provision_objects`` is ``true``.
    """
    if not cfg.provision_objects:
        logger.debug("provision_objects=false; skipping DDL execution.")
        return

    sql_dir = Path(__file__).resolve().parent.parent / "sql" / "forecast_mart"
    for fname in ("ddl.sql", "views.sql"):
        fpath = sql_dir / fname
        if not fpath.exists():
            logger.warning("SQL file not found: %s", fpath)
            continue
        sql_text = fpath.read_text(encoding="utf-8")
        logger.info("Executing %s (%d chars)", fname, len(sql_text))
        cur = conn.cursor()
        try:
            for raw_stmt in sql_text.split(";"):
                # Strip comment-only lines to decide if there is real SQL
                lines = [ln for ln in raw_stmt.splitlines()
                         if not ln.strip().startswith("--")]
                if "\n".join(lines).strip():
                    cur.execute(raw_stmt)
        finally:
            cur.close()
    logger.info("Provisioning complete.")


def ensure_table_exists(conn, table_name: str, cfg: "SnowflakeExportConfig") -> bool:
    """
    Ensure that `table_name` exists in cfg.database/cfg.schema.

    Returns:
      True  - table exists (or was successfully provisioned when cfg.provision_objects True)
      False - table missing and provisioning not allowed (caller should treat as non-fatal unless cfg.fail_on_export_error True)
    """
    db = (cfg.database or "").upper()
    schema = (cfg.schema or "").upper()
    tbl = (table_name or "").upper()

    cur = conn.cursor()
    try:
        q = (
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_CATALOG = '{db}' AND TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{tbl}'"
        )
        cur.execute(q)
        row = cur.fetchone()
        if row and row[0] > 0:
            return True

        if getattr(cfg, "provision_objects", False):
            logger.info(
                "Table %s not found in %s.%s — attempting to provision objects because provision_objects=True",
                tbl,
                db,
                schema,
            )
            try:
                base_dir = os.path.join(os.path.dirname(__file__), "..", "sql", "forecast_mart")
                ddl_path = os.path.join(base_dir, "ddl.sql")
                views_path = os.path.join(base_dir, "views.sql")

                for path in (ddl_path, views_path):
                    logger.debug("Executing SQL file for provisioning: %s", path)
                    with open(path, "r", encoding="utf-8") as fh:
                        sql_text = fh.read()
                    stmts = [s.strip() for s in sql_text.split(";") if s.strip()]
                    for stmt in stmts:
                        cur.execute(stmt)

                cur.execute(q)
                row2 = cur.fetchone()
                if row2 and row2[0] > 0:
                    logger.info("Provisioned objects and found table %s.%s.%s", db, schema, tbl)
                    return True

                logger.error("Provisioning completed but table %s still missing", tbl)
                return False
            except Exception as exc:
                logger.error("Provisioning failed: %s", exc, exc_info=True)
                return _handle_export_error(exc, cfg, context="ensure_table_exists/provision")
        else:
            logger.warning("Table %s not found in %s.%s and provision_objects=False", tbl, db, schema)
            return False
    except Exception as exc:
        logger.error("Error checking table existence for %s: %s", tbl, exc, exc_info=True)
        return _handle_export_error(exc, cfg, context="ensure_table_exists/check")
    finally:
        try:
            cur.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Write helpers
# ---------------------------------------------------------------------------

# Snowflake DDL DATE columns — must be written as Python ``datetime.date``
# (not pd.Timestamp) so the parquet staging does not emit nanosecond ints
# that Snowflake cannot cast to DATE.
_SNOWFLAKE_DATE_COLS = frozenset({
    "AS_OF_DATE", "DATE", "MONTH_START", "WINDOW_START", "WINDOW_END",
})

_SNOWFLAKE_TIMESTAMP_COLS = frozenset({
    "CREATED_AT",
})


def _coerce_dates_for_snowflake(df: pd.DataFrame) -> pd.DataFrame:
    """Convert datetime columns so ``write_pandas`` parquet staging emits
    types Snowflake can parse.

    * ``DATE`` columns → Python ``datetime.date``
    * ``TIMESTAMP_NTZ`` columns → Python ``datetime`` (naive)

    Without this, pandas ``datetime64[ns]`` values are staged as
    nanosecond-epoch integers that Snowflake rejects with
    *"Timestamp '(seconds_since_epoch=…)' is not recognized"*.
    """
    for col in df.columns:
        if not pd.api.types.is_datetime64_any_dtype(df[col]):
            continue
        if col in _SNOWFLAKE_DATE_COLS:
            df[col] = df[col].apply(lambda x: x.date() if pd.notna(x) else None)
        elif col in _SNOWFLAKE_TIMESTAMP_COLS:
            # Convert to ISO-8601 string; Snowflake TIMESTAMP_NTZ parses
            # these natively and this avoids nanosecond-int parquet issues.
            df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    return df


def _write_pandas(
    conn,
    df: pd.DataFrame,
    table_name: str,
    cfg: SnowflakeExportConfig,
    auto_create_table: bool = False,
) -> bool:
    """
    Bulk-append a DataFrame to a Snowflake table using ``write_pandas``.

    Returns True on success, False on failure.
    """
    if df is None or df.empty:
        logger.debug("No rows to write for %s; skipping.", table_name)
        return True

    try:
        from snowflake.connector.pandas_tools import write_pandas  # type: ignore

        # Validate table existence when caller does not want auto-create.
        if not auto_create_table:
            try:
                table_ok = ensure_table_exists(conn, table_name, cfg)
                if not table_ok:
                    msg = f"Target table {cfg.database}.{cfg.schema}.{table_name} does not exist and provisioning is disabled"
                    logger.error(msg)
                    return _handle_export_error(Exception(msg), cfg, context="_write_pandas ensure_table_exists")
            except Exception as exc:
                return _handle_export_error(exc, cfg, context="_write_pandas ensure_table_exists")

        # Ensure uppercase column names to match Snowflake DDL
        df = df.copy()
        df.columns = [c.upper() for c in df.columns]

        # Convert pd.Timestamp → datetime.date for Snowflake DATE columns
        df = _coerce_dates_for_snowflake(df)

        success, _nchunks, nrows, _output = write_pandas(
            conn,
            df,
            table_name=table_name,
            database=cfg.database,
            schema=cfg.schema,
            auto_create_table=auto_create_table,
        )
        logger.info(
            "Wrote %d rows to %s.%s.%s (success=%s)",
            nrows,
            cfg.database,
            cfg.schema,
            table_name,
            success,
        )
        return bool(success)
    except Exception as exc:
        logger.error("Failed to write to %s: %s", table_name, exc, exc_info=True)
        return _handle_export_error(exc, cfg, context=f"_write_pandas table={table_name}")


def _stage_and_merge(
    conn,
    df: pd.DataFrame,
    prod_table: str,
    join_cols: list[str],
    cfg: SnowflakeExportConfig,
    run_id: str,
) -> bool:
    """
    Stage *df* into a per-run staging table, MERGE into *prod_table* using
    *join_cols* with null-safe equality, then drop the staging table.

    Returns True on success, False on non-fatal failure (or re-raises if
    cfg.fail_on_export_error is True via _handle_export_error).
    """
    database = cfg.database
    schema = cfg.schema
    prod_table = prod_table.upper()
    safe_run = run_id.replace("-", "").upper()[:12]
    stg_table = f"STG_{prod_table}_{safe_run}"

    full_prod = f"{database}.{schema}.{prod_table}"
    full_stg = f"{database}.{schema}.{stg_table}"

    cur = conn.cursor()
    try:
        create_sql = f"""
            CREATE TABLE {full_stg} AS
            SELECT * FROM {full_prod} WHERE 1=0
        """
        cur.execute(create_sql)

        ok = _write_pandas(conn, df, stg_table, cfg, auto_create_table=False)
        if not ok:
            return False

        cur.execute(f"SELECT * FROM {full_stg} LIMIT 0")
        cols = [c[0].upper() for c in cur.description]

        effective_join_cols = [c.upper() for c in join_cols if c.upper() in cols]
        if not effective_join_cols:
            raise ValueError(
                f"No join columns found in target schema for {prod_table}; "
                f"requested={join_cols}, available={cols}"
            )

        on_clauses = []
        for c_up in effective_join_cols:
            on_clauses.append(f"((t.{c_up} IS NULL AND s.{c_up} IS NULL) OR t.{c_up} = s.{c_up})")
        on_clause = " AND ".join(on_clauses)

        insert_cols = ", ".join(cols)
        insert_vals = ", ".join([f"s.{c}" for c in cols])

        merge_sql = f"""
            MERGE INTO {full_prod} AS t
            USING {full_stg} AS s
            ON {on_clause}
            WHEN NOT MATCHED THEN
              INSERT ({insert_cols})
              VALUES ({insert_vals})
        """
        cur.execute(merge_sql)

        cur.execute(f"DROP TABLE IF EXISTS {full_stg}")

        logger.info("Staged and merged %d rows from %s into %s", len(df), full_stg, full_prod)
        return True
    except Exception as exc:
        try:
            cur.execute(f"DROP TABLE IF EXISTS {full_stg}")
        except Exception:
            logger.debug("Failed to clean up staging table %s", full_stg, exc_info=True)
        return _handle_export_error(exc, cfg, context=f"_stage_and_merge target={prod_table}")
    finally:
        cur.close()


# ---------------------------------------------------------------------------
# Public API — append-only writers
# ---------------------------------------------------------------------------

# SQL template for FCST_DIM_RUN — uses TO_TIMESTAMP_NTZ and PARSE_JSON so
# CREATED_AT lands as a real timestamp and CONFIG as a JSON-object VARIANT.
_INSERT_RUN_SQL = """
INSERT INTO {database}.{schema}.FCST_DIM_RUN
  (RUN_ID, CREATED_AT, AS_OF_DATE, POSTING_LAG_DAYS,
   CODE_SHA, CONFIG_HASH, MODEL_TYPE, NOTES, CONFIG)
SELECT
  %(run_id)s,
  TO_TIMESTAMP_NTZ(%(created_at)s),
  %(as_of_date)s,
  %(posting_lag_days)s,
  %(code_sha)s,
  %(config_hash)s,
  %(model_type)s,
  %(notes)s,
  PARSE_JSON(%(config_json)s)
"""


def insert_run_row(
    conn,
    cfg: SnowflakeExportConfig,
    run_id: str,
    as_of_date: Optional[str],
    posting_lag_days: Optional[int],
    code_sha: str,
    config_hash: str,
    model_type: str,
    notes: str = "",
    config_dict: Optional[Dict] = None,
) -> bool:
    """Insert a single row into ``FCST_DIM_RUN`` using direct SQL.

    Uses ``TO_TIMESTAMP_NTZ`` for CREATED_AT and ``PARSE_JSON`` for CONFIG
    so the column lands as a native TIMESTAMP and a JSON-object VARIANT
    respectively.
    """
    sql = _INSERT_RUN_SQL.format(database=cfg.database, schema=cfg.schema)
    params = {
        "run_id": run_id,
        "created_at": format_created_at(_now_utc()),
        "as_of_date": as_of_date,
        "posting_lag_days": posting_lag_days,
        "code_sha": code_sha,
        "config_hash": config_hash,
        "model_type": model_type,
        "notes": notes or "",
        "config_json": json.dumps(redact_config(config_dict), default=str),
    }
    try:
        cur = conn.cursor()
        try:
            cur.execute(sql, params)
        finally:
            cur.close()
        logger.info(
            "Inserted run row %s into %s.%s.FCST_DIM_RUN",
            run_id,
            cfg.database,
            cfg.schema,
        )
        return True
    except Exception as exc:
        logger.error("Failed to insert run row: %s", exc, exc_info=True)
        return _handle_export_error(exc, cfg, context="insert_run_row")


# Keep old name as alias for backward compatibility
insert_run = insert_run_row


def append_monthly_predictions(
    conn,
    cfg: SnowflakeExportConfig,
    df: pd.DataFrame,
    run_id: str,
) -> bool:
    """Append rows to ``FCST_FCT_MONTHLY_PRED``."""
    if not cfg.write_monthly_predictions:
        logger.debug("write_monthly_predictions=false; skipping.")
        return True
    if df is None or df.empty:
        return True

    out = df.copy()
    out["RUN_ID"] = run_id
    out["CREATED_AT"] = _now_utc()

    # Normalise expected columns
    col_map = {
        "date": "MONTH_START",
        "month_start": "MONTH_START",
        "prediction": "Y_PRED_TOTAL",
        "y_pred": "Y_PRED_TOTAL",
        "y_pred_total": "Y_PRED_TOTAL",
        "y_true": "Y_TRUE_TOTAL",
        "y_true_total": "Y_TRUE_TOTAL",
        "split": "SPLIT",
        "segment": "SPLIT",
        "horizon_month": "HORIZON_MONTH",
        "roll_up_shop": "ROLL_UP_SHOP",
        "sec_comp_code": "SEC_COMP_CODE",
        "profit_center": "SEC_COMP_CODE",
        "profit center": "SEC_COMP_CODE",
        "area": "AREA",
        "division": "DIVISION",
        "bill_to_cust_grouping": "BILL_TO_CUST_GROUPING",
        "adj_cust_grouping": "ADJ_CUST_GROUPING",
    }
    out.rename(columns={k: v for k, v in col_map.items() if k in out.columns}, inplace=True)

    keep = [
        "RUN_ID", "MONTH_START", "Y_PRED_TOTAL", "Y_TRUE_TOTAL", "SPLIT", "HORIZON_MONTH",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION",
        "BILL_TO_CUST_GROUPING", "ADJ_CUST_GROUPING", "CREATED_AT",
    ]
    for c in keep:
        if c not in out.columns:
            out[c] = None
    out = out[keep]

    join_cols = [
        "RUN_ID", "MONTH_START", "SPLIT",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION",
        "BILL_TO_CUST_GROUPING", "ADJ_CUST_GROUPING",
    ]
    return _stage_and_merge(conn, out, "FCST_FCT_MONTHLY_PRED", join_cols, cfg, run_id)


def append_daily_predictions(
    conn,
    cfg: SnowflakeExportConfig,
    df: pd.DataFrame,
    run_id: str,
) -> bool:
    """Append rows to ``FCST_FCT_DAILY_PRED``."""
    if not cfg.write_daily_predictions:
        logger.debug("write_daily_predictions=false; skipping.")
        return True
    if df is None or df.empty:
        return True

    out = df.copy()
    out["RUN_ID"] = run_id
    out["CREATED_AT"] = _now_utc()

    col_map = {
        "date": "DATE",
        "month_start": "MONTH_START",
        "y_pred": "Y_PRED",
        "y_true": "Y_TRUE",
        "forecast_amount": "FORECAST_AMOUNT",
        "is_actual": "IS_ACTUAL",
        "as_of_date": "AS_OF_DATE",
        "strategy": "STRATEGY",
        "month_total_model": "MONTH_TOTAL_MODEL",
        "month_total_final": "MONTH_TOTAL_FINAL",
        "expected_mtd_share": "EXPECTED_MTD_SHARE",
        "multiplier_applied": "MULTIPLIER_APPLIED",
        "horizon_day": "HORIZON_DAY",
        "roll_up_shop": "ROLL_UP_SHOP",
        "sec_comp_code": "SEC_COMP_CODE",
        "profit_center": "SEC_COMP_CODE",
        "profit center": "SEC_COMP_CODE",
        "area": "AREA",
        "division": "DIVISION",
        "bill_to_cust_grouping": "BILL_TO_CUST_GROUPING",
        "adj_cust_grouping": "ADJ_CUST_GROUPING",
    }
    out.rename(columns={k: v for k, v in col_map.items() if k in out.columns}, inplace=True)

    keep = [
        "RUN_ID", "DATE", "MONTH_START", "Y_PRED", "Y_TRUE", "FORECAST_AMOUNT",
        "IS_ACTUAL",
        "AS_OF_DATE", "STRATEGY", "MONTH_TOTAL_MODEL", "MONTH_TOTAL_FINAL",
        "EXPECTED_MTD_SHARE", "MULTIPLIER_APPLIED", "HORIZON_DAY",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION",
        "BILL_TO_CUST_GROUPING", "ADJ_CUST_GROUPING", "CREATED_AT",
    ]
    for c in keep:
        if c not in out.columns:
            out[c] = None
    out = out[keep]

    join_cols = [
        "RUN_ID", "DATE", "STRATEGY",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION",
        "BILL_TO_CUST_GROUPING", "ADJ_CUST_GROUPING",
    ]
    return _stage_and_merge(conn, out, "FCST_FCT_DAILY_PRED", join_cols, cfg, run_id)


def append_backtest_intramonth(
    conn,
    cfg: SnowflakeExportConfig,
    df: pd.DataFrame,
    run_id: str,
) -> bool:
    """Append rows to ``FCST_FCT_BACKTEST_INTRAMONTH``."""
    if not cfg.write_backtests:
        logger.debug("write_backtests=false; skipping.")
        return True
    if df is None or df.empty:
        return True

    out = df.copy()
    out["RUN_ID"] = run_id
    out["CREATED_AT"] = _now_utc()

    col_map = {
        "month_start": "MONTH_START",
        "as_of_day": "AS_OF_DAY",
        "strategy": "STRATEGY",
        "blend_alpha": "BLEND_ALPHA",
        "min_expected_share": "MIN_EXPECTED_SHARE",
        "max_multiplier": "MAX_MULTIPLIER",
        "posting_lag_days": "POSTING_LAG_DAYS",
        "remainder_wape": "REMAINDER_WAPE",
        "remainder_mae": "REMAINDER_MAE",
        "remainder_abs_error_sum": "REMAINDER_ABS_ERROR_SUM",
        "full_month_error": "FULL_MONTH_ERROR",
        "full_month_error_pct": "FULL_MONTH_ERROR_PCT",
        "month_total_final": "MONTH_TOTAL_FINAL",
        "mtd_actual": "MTD_ACTUAL",
        "expected_mtd_share": "EXPECTED_MTD_SHARE",
        "multiplier_applied": "MULTIPLIER_APPLIED",
        "roll_up_shop": "ROLL_UP_SHOP",
        "sec_comp_code": "SEC_COMP_CODE",
        "profit_center": "SEC_COMP_CODE",
        "profit center": "SEC_COMP_CODE",
        "area": "AREA",
        "division": "DIVISION",
    }
    out.rename(columns={k: v for k, v in col_map.items() if k in out.columns}, inplace=True)

    keep = [
        "RUN_ID", "MONTH_START", "AS_OF_DAY", "STRATEGY", "BLEND_ALPHA",
        "MIN_EXPECTED_SHARE", "MAX_MULTIPLIER", "POSTING_LAG_DAYS",
        "REMAINDER_WAPE", "REMAINDER_MAE", "REMAINDER_ABS_ERROR_SUM",
        "FULL_MONTH_ERROR", "FULL_MONTH_ERROR_PCT", "MONTH_TOTAL_FINAL",
        "MTD_ACTUAL", "EXPECTED_MTD_SHARE", "MULTIPLIER_APPLIED",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION", "CREATED_AT",
    ]
    for c in keep:
        if c not in out.columns:
            out[c] = None
    out = out[keep]

    join_cols = [
        "RUN_ID", "MONTH_START", "AS_OF_DAY", "STRATEGY",
        "ROLL_UP_SHOP", "SEC_COMP_CODE", "AREA", "DIVISION",
    ]
    return _stage_and_merge(conn, out, "FCST_FCT_BACKTEST_INTRAMONTH", join_cols, cfg, run_id)


def append_metrics(
    conn,
    cfg: SnowflakeExportConfig,
    df: pd.DataFrame,
    run_id: str,
) -> bool:
    """Append rows to ``FCST_FCT_METRIC``."""
    if not cfg.write_metrics:
        logger.debug("write_metrics=false; skipping.")
        return True
    if df is None or df.empty:
        return True

    out = df.copy()
    out["RUN_ID"] = run_id
    out["CREATED_AT"] = _now_utc()

    col_map = {
        "grain": "GRAIN",
        "split": "SPLIT",
        "metric_name": "METRIC_NAME",
        "metric_value": "METRIC_VALUE",
        "window_start": "WINDOW_START",
        "window_end": "WINDOW_END",
    }
    out.rename(columns={k: v for k, v in col_map.items() if k in out.columns}, inplace=True)

    keep = [
        "RUN_ID", "GRAIN", "SPLIT", "METRIC_NAME", "METRIC_VALUE",
        "WINDOW_START", "WINDOW_END", "CREATED_AT",
    ]
    for c in keep:
        if c not in out.columns:
            out[c] = None
    out = out[keep]

    join_cols = ["RUN_ID", "GRAIN", "METRIC_NAME", "WINDOW_START", "WINDOW_END", "SPLIT"]
    return _stage_and_merge(conn, out, "FCST_FCT_METRIC", join_cols, cfg, run_id)


# ---------------------------------------------------------------------------
# Convenience: metrics dict → tidy DataFrame
# ---------------------------------------------------------------------------

def metrics_dict_to_df(
    metrics: Dict[str, Dict[str, Any]],
    grain: str = "monthly",
) -> pd.DataFrame:
    """
    Convert the nested ``forecaster.metrics`` dict into a tidy DataFrame
    suitable for ``append_metrics()``.

    Expected input shape::

        {
            "validation": {"mae": 1.2, "wape": 5.3, ...},
            "test":       {"mae": 1.5, "wape": 6.1, ...},
        }
    """
    rows = []
    for split_name, metric_dict in (metrics or {}).items():
        if not isinstance(metric_dict, dict):
            continue
        for metric_name, value in metric_dict.items():
            if value is None:
                continue
            rows.append(
                {
                    "grain": grain,
                    "split": split_name,
                    "metric_name": f"{split_name}_{metric_name}",
                    "metric_value": float(value),
                }
            )
    return pd.DataFrame(rows) if rows else pd.DataFrame()


# ---------------------------------------------------------------------------
# Top-level orchestrator
# ---------------------------------------------------------------------------

def export_forecast_mart(
    config,
    run_id: str,
    code_sha: str,
    config_hash: str,
    model_type: str,
    as_of_date: Optional[str] = None,
    posting_lag_days: Optional[int] = None,
    notes: str = "",
    monthly_predictions_df: Optional[pd.DataFrame] = None,
    daily_predictions_df: Optional[pd.DataFrame] = None,
    backtest_df: Optional[pd.DataFrame] = None,
    metrics_df: Optional[pd.DataFrame] = None,
    run_config_snapshot: Optional[Dict] = None,
) -> bool:
    """
    One-call export: gates on feature flags, opens connection, writes all
    enabled tables, then closes.

    Returns True if everything succeeded (or was skipped), False if any
    write failed and ``fail_on_export_error`` is false.  Raises on failure
    only when ``fail_on_export_error`` is true.
    """
    cfg = SnowflakeExportConfig.from_config(config)

    if not cfg.is_export_enabled:
        logger.info(
            "Forecast mart export skipped (mart_enabled=%s, "
            "export_to_snowflake=%s, sf_export_enabled=%s).",
            cfg.mart_enabled,
            cfg.export_to_snowflake,
            cfg.sf_export_enabled,
        )
        return True

    conn = get_connection(cfg)
    if conn is None:
        msg = "Snowflake connection unavailable; forecast mart export skipped."
        if cfg.fail_on_export_error:
            raise RuntimeError(msg)
        logger.warning(msg)
        return False

    all_ok = True
    try:
        # Optional DDL provisioning (must be explicitly enabled)
        provision_objects(cfg, conn)

        # Run dimension row (direct SQL — ensures TIMESTAMP_NTZ + VARIANT)
        ok = insert_run_row(
            conn,
            cfg,
            run_id=run_id,
            as_of_date=as_of_date,
            posting_lag_days=posting_lag_days,
            code_sha=code_sha,
            config_hash=config_hash,
            model_type=model_type,
            notes=notes,
            config_dict=(
                run_config_snapshot
                if isinstance(run_config_snapshot, dict)
                else (config.config if hasattr(config, "config") else None)
            ),
        )
        all_ok = all_ok and ok

        # Fact tables
        ok = append_monthly_predictions(conn, cfg, monthly_predictions_df, run_id)
        all_ok = all_ok and ok

        ok = append_daily_predictions(conn, cfg, daily_predictions_df, run_id)
        all_ok = all_ok and ok

        ok = append_backtest_intramonth(conn, cfg, backtest_df, run_id)
        all_ok = all_ok and ok

        ok = append_metrics(conn, cfg, metrics_df, run_id)
        all_ok = all_ok and ok

    except Exception as exc:
        logger.error("Forecast mart export error: %s", exc, exc_info=True)
        if cfg.fail_on_export_error:
            raise
        all_ok = False
    finally:
        try:
            conn.close()
        except Exception:
            pass

    if all_ok:
        logger.info("Forecast mart export completed for run %s.", run_id)
    else:
        logger.warning("Forecast mart export had failures for run %s.", run_id)

    return all_ok
