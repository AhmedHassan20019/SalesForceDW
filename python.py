from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import quote_plus

# Keep process temp paths on F: before pandas/requests do substantial work.
TEMP_DIR = Path(r"F:\Salesforce_ETL_Temp")
TEMP_DIR.mkdir(parents=True, exist_ok=True)
os.environ["TMP"] = str(TEMP_DIR)
os.environ["TEMP"] = str(TEMP_DIR)
os.environ["TMPDIR"] = str(TEMP_DIR)

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.pool import NullPool
from urllib3.util.retry import Retry


CONFIG_PATH = Path(r"C:\Salesforce_ETL\config.json")

RAW_SCHEMA = "raw"
CONTROL_SCHEMA = "ctl"
STAGING_SCHEMA = "staging"

PANDAS_CHUNK_ROWS = 2_000
SQL_CHUNK_SIZE = 500
BULK_MAX_RECORDS = 50_000
REQUEST_TIMEOUT_SECONDS = 300
JOB_POLL_SECONDS = 5
RESUME_INSERT_BATCH_ROWS = 250

# Salesforce API name -> SQL raw table.
OBJECTS: dict[str, str] = {
    # "Contact": "salesforce_contact",
    "npe01__OppPayment__c": "salesforce_payment",

    # "Opportunity": "salesforce_opportunity",
    # "npe03__Recurring_Donation__c": "salesforce_recurring_donation",
    # "npsp__Allocation__c": "salesforce_item_allocation",
    # "Campaign": "salesforce_campaign",
    # "Sponsorship__c": "salesforce_sponsorship",
    # "Sponsorship_Unit__c": "salesforce_sponsorship_unit",
    # "npsp__General_Accounting_Unit__c": "salesforce_item",
}

# Only ctl.etl_run_control rows with status='Succeeded' are treated as complete.
# Existing tables with Failed/Running runs are not trusted and will be rebuilt,
# except Opportunity, which uses the dedicated missing-ID resume logic.

OPPORTUNITY_OBJECT = "Opportunity"
OPPORTUNITY_TABLE = "salesforce_opportunity"


def utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_datetime(value: Any) -> datetime | None:
    if value is None or value == "":
        return None

    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(parsed):
        return None

    return parsed.to_pydatetime().replace(tzinfo=None)


def format_soql_datetime(value: datetime) -> str:
    aware = (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )
    return aware.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def quote_identifier(value: str) -> str:
    return "[" + value.replace("]", "]]") + "]"


def load_config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        raise FileNotFoundError(f"Config file not found: {CONFIG_PATH}")

    with CONFIG_PATH.open("r", encoding="utf-8") as file:
        config = json.load(file)

    required_sf = {"domain", "client_id", "client_secret", "api_version"}
    required_sql = {"server", "database", "driver"}

    missing_sf = required_sf - set(config.get("salesforce", {}))
    missing_sql = required_sql - set(config.get("sql_server", {}))

    if missing_sf:
        raise ValueError(
            "Missing Salesforce config values: "
            + ", ".join(sorted(missing_sf))
        )

    if missing_sql:
        raise ValueError(
            "Missing SQL Server config values: "
            + ", ".join(sorted(missing_sql))
        )

    return config


def build_session() -> requests.Session:
    retry = Retry(
        total=8,
        connect=8,
        read=8,
        status=8,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        respect_retry_after_header=True,
    )

    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def authenticate(
    session: requests.Session,
    sf_config: dict[str, Any],
) -> tuple[str, str]:
    response = session.post(
        sf_config["domain"].rstrip("/") + "/services/oauth2/token",
        data={
            "grant_type": "client_credentials",
            "client_id": sf_config["client_id"],
            "client_secret": sf_config["client_secret"],
        },
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    if not response.ok:
        raise RuntimeError(
            f"Salesforce authentication failed "
            f"({response.status_code}): {response.text}"
        )

    payload = response.json()
    return payload["access_token"], payload["instance_url"].rstrip("/")



def authorized_request(
    session: requests.Session,
    method: str,
    url: str,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    **kwargs: Any,
) -> requests.Response:
    """Refresh the Salesforce OAuth token once when a long run gets HTTP 401."""
    response = session.request(method, url, headers=headers, **kwargs)

    if response.status_code == 401:
        print("Salesforce token expired. Refreshing OAuth token...")
        response.close()

        access_token, _ = authenticate(session, sf_config)
        headers["Authorization"] = f"Bearer {access_token}"

        response = session.request(method, url, headers=headers, **kwargs)

    return response


def build_engine(sql_config: dict[str, Any]) -> Engine:
    odbc = (
        f"DRIVER={{{sql_config['driver']}}};"
        f"SERVER={sql_config['server']};"
        f"DATABASE={sql_config['database']};"
        "Trusted_Connection=yes;"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
    )

    return create_engine(
        "mssql+pyodbc:///?odbc_connect=" + quote_plus(odbc),
        fast_executemany=True,
        poolclass=NullPool,
        future=True,
    )


def ensure_database_objects(engine: Engine) -> None:
    sql = """
    IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'raw')
        EXEC('CREATE SCHEMA raw');

    IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'ctl')
        EXEC('CREATE SCHEMA ctl');

    IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'staging')
        EXEC('CREATE SCHEMA staging');

    IF OBJECT_ID('ctl.etl_run_control', 'U') IS NULL
    BEGIN
        CREATE TABLE ctl.etl_run_control
        (
            run_id BIGINT IDENTITY(1,1) PRIMARY KEY,
            object_name NVARCHAR(100) NOT NULL,
            load_type NVARCHAR(20) NOT NULL,
            start_time DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
            end_time DATETIME2 NULL,
            status NVARCHAR(20) NOT NULL DEFAULT 'Running',
            rows_extracted BIGINT NULL,
            rows_loaded BIGINT NULL,
            error_message NVARCHAR(MAX) NULL
        );
    END;

    IF OBJECT_ID('ctl.watermark_control', 'U') IS NULL
    BEGIN
        CREATE TABLE ctl.watermark_control
        (
            object_name NVARCHAR(100) PRIMARY KEY,
            watermark_column NVARCHAR(100) NOT NULL,
            last_watermark_value DATETIME2 NULL,
            last_success_run_id BIGINT NULL,
            updated_at DATETIME2 NOT NULL DEFAULT SYSDATETIME()
        );
    END;

    UPDATE ctl.etl_run_control
    SET
        end_time = COALESCE(end_time, SYSDATETIME()),
        status = 'Failed',
        error_message = COALESCE(
            error_message,
            'ETL was interrupted or stopped before completion.'
        )
    WHERE status = 'Running';
    """

    with engine.begin() as connection:
        connection.exec_driver_sql(sql)


def table_exists(engine: Engine, schema: str, table_name: str) -> bool:
    """Check table existence without SQLAlchemy schema reflection."""
    sql = text(
        """
        SELECT CASE WHEN EXISTS
        (
            SELECT 1
            FROM sys.tables AS t
            INNER JOIN sys.schemas AS s
                ON s.schema_id = t.schema_id
            WHERE s.name = :schema_name
              AND t.name = :table_name
        )
        THEN 1 ELSE 0 END;
        """
    )

    with engine.connect() as connection:
        return bool(
            connection.execute(
                sql,
                {
                    "schema_name": schema,
                    "table_name": table_name,
                },
            ).scalar_one()
        )


def get_table_columns(
    engine: Engine,
    schema: str,
    table_name: str,
) -> list[str]:
    """Read column names directly, avoiding expensive index reflection."""
    sql = text(
        """
        SELECT c.name
        FROM sys.columns AS c
        INNER JOIN sys.tables AS t
            ON t.object_id = c.object_id
        INNER JOIN sys.schemas AS s
            ON s.schema_id = t.schema_id
        WHERE s.name = :schema_name
          AND t.name = :table_name
        ORDER BY c.column_id;
        """
    )

    with engine.connect() as connection:
        return [
            str(row[0])
            for row in connection.execute(
                sql,
                {
                    "schema_name": schema,
                    "table_name": table_name,
                },
            )
        ]


def latest_successful_run_id(
    engine: Engine,
    object_name: str,
) -> int | None:
    sql = text(
        """
        SELECT TOP (1) run_id
        FROM ctl.etl_run_control
        WHERE object_name = :object_name
          AND status = 'Succeeded'
        ORDER BY run_id DESC;
        """
    )

    with engine.connect() as connection:
        value = connection.execute(
            sql,
            {"object_name": object_name},
        ).scalar()

    return int(value) if value is not None else None


def start_run(
    engine: Engine,
    object_name: str,
    load_type: str,
) -> int:
    sql = text(
        """
        INSERT INTO ctl.etl_run_control
        (
            object_name,
            load_type,
            status,
            start_time
        )
        OUTPUT INSERTED.run_id
        VALUES
        (
            :object_name,
            :load_type,
            'Running',
            SYSDATETIME()
        );
        """
    )

    with engine.begin() as connection:
        return int(
            connection.execute(
                sql,
                {
                    "object_name": object_name,
                    "load_type": load_type,
                },
            ).scalar_one()
        )


def finish_run(
    engine: Engine,
    run_id: int,
    status: str,
    rows_extracted: int,
    rows_loaded: int,
    error_message: str | None = None,
) -> None:
    sql = text(
        """
        UPDATE ctl.etl_run_control
        SET
            end_time = SYSDATETIME(),
            status = :status,
            rows_extracted = :rows_extracted,
            rows_loaded = :rows_loaded,
            error_message = :error_message
        WHERE run_id = :run_id;
        """
    )

    with engine.begin() as connection:
        connection.execute(
            sql,
            {
                "run_id": run_id,
                "status": status,
                "rows_extracted": rows_extracted,
                "rows_loaded": rows_loaded,
                "error_message": error_message,
            },
        )


def get_watermark(
    engine: Engine,
    object_name: str,
) -> tuple[str, datetime] | None:
    sql = text(
        """
        SELECT watermark_column, last_watermark_value
        FROM ctl.watermark_control
        WHERE object_name = :object_name;
        """
    )

    with engine.connect() as connection:
        row = connection.execute(
            sql,
            {"object_name": object_name},
        ).mappings().first()

    if not row:
        return None

    parsed = parse_datetime(row["last_watermark_value"])
    if parsed is None:
        return None

    return str(row["watermark_column"]), parsed


def update_watermark(
    engine: Engine,
    object_name: str,
    watermark_column: str,
    watermark_value: datetime,
    run_id: int | None,
) -> None:
    sql = text(
        """
        MERGE ctl.watermark_control AS target
        USING
        (
            SELECT
                :object_name AS object_name,
                :watermark_column AS watermark_column,
                :watermark_value AS last_watermark_value,
                :run_id AS last_success_run_id
        ) AS source
        ON target.object_name = source.object_name
        WHEN MATCHED THEN
            UPDATE SET
                watermark_column = source.watermark_column,
                last_watermark_value = source.last_watermark_value,
                last_success_run_id = source.last_success_run_id,
                updated_at = SYSDATETIME()
        WHEN NOT MATCHED THEN
            INSERT
            (
                object_name,
                watermark_column,
                last_watermark_value,
                last_success_run_id,
                updated_at
            )
            VALUES
            (
                source.object_name,
                source.watermark_column,
                source.last_watermark_value,
                source.last_success_run_id,
                SYSDATETIME()
            );
        """
    )

    with engine.begin() as connection:
        connection.execute(
            sql,
            {
                "object_name": object_name,
                "watermark_column": watermark_column,
                "watermark_value": watermark_value,
                "run_id": run_id,
            },
        )


def derive_raw_watermark(
    engine: Engine,
    table_name: str,
    watermark_column: str,
) -> datetime | None:
    columns = set(get_table_columns(engine, RAW_SCHEMA, table_name))
    if watermark_column not in columns:
        return None

    # TRY_CONVERT handles varchar(max) timestamp columns safely.
    sql = text(
        f"""
        SELECT MAX(TRY_CONVERT(datetime2, {quote_identifier(watermark_column)}))
        FROM {quote_identifier(RAW_SCHEMA)}.{quote_identifier(table_name)};
        """
    )

    with engine.connect() as connection:
        return parse_datetime(connection.execute(sql).scalar())


def get_salesforce_metadata(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    instance_url: str,
    api_version: str,
    object_name: str,
) -> tuple[list[str], str]:
    url = (
        f"{instance_url}/services/data/{api_version}/"
        f"sobjects/{object_name}/describe"
    )

    response = authorized_request(
        session,
        "GET",
        url,
        headers,
        sf_config,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    if not response.ok:
        raise RuntimeError(
            f"Describe failed for {object_name} "
            f"({response.status_code}): {response.text}"
        )

    excluded_types = {"address", "location", "base64"}
    fields = [
        field["name"]
        for field in response.json()["fields"]
        if not field.get("deprecatedAndHidden", False)
        and field.get("type") not in excluded_types
    ]

    if "Id" in fields:
        fields.remove("Id")
        fields.insert(0, "Id")

    field_names = set(fields)
    if "SystemModstamp" in field_names:
        watermark_column = "SystemModstamp"
    elif "LastModifiedDate" in field_names:
        watermark_column = "LastModifiedDate"
    else:
        raise RuntimeError(
            f"{object_name} has no SystemModstamp or LastModifiedDate."
        )

    return fields, watermark_column


def get_source_upper_watermark(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    instance_url: str,
    api_version: str,
    object_name: str,
    watermark_column: str,
) -> datetime | None:
    soql = (
        f"SELECT {watermark_column} "
        f"FROM {object_name} "
        f"ORDER BY {watermark_column} DESC "
        "LIMIT 1"
    )

    response = authorized_request(
        session,
        "GET",
        f"{instance_url}/services/data/{api_version}/queryAll",
        headers,
        sf_config,
        params={"q": soql},
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    if not response.ok:
        raise RuntimeError(
            f"Could not read source watermark for {object_name} "
            f"({response.status_code}): {response.text}"
        )

    records = response.json().get("records", [])
    if not records:
        return None

    return parse_datetime(records[0].get(watermark_column))


def create_bulk_job(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    instance_url: str,
    api_version: str,
    soql: str,
) -> str:
    request_headers = {**headers, "Content-Type": "application/json"}

    response = authorized_request(
        session,
        "POST",
        f"{instance_url}/services/data/{api_version}/jobs/query",
        request_headers,
        sf_config,
        json={
            "operation": "queryAll",
            "query": soql,
            "contentType": "CSV",
            "columnDelimiter": "COMMA",
            "lineEnding": "LF",
        },
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    headers["Authorization"] = request_headers["Authorization"]

    if not response.ok:
        raise RuntimeError(
            f"Bulk API rejected the query "
            f"({response.status_code}): {response.text}"
        )

    return response.json()["id"]


def wait_for_bulk_job(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    instance_url: str,
    api_version: str,
    job_id: str,
) -> dict[str, Any]:
    url = (
        f"{instance_url}/services/data/{api_version}/"
        f"jobs/query/{job_id}"
    )

    while True:
        response = session.get(
            url,
            headers=headers,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )

        if not response.ok:
            raise RuntimeError(
                f"Bulk status failed "
                f"({response.status_code}): {response.text}"
            )

        status = response.json()
        state = status["state"]

        print(
            f"Bulk job {job_id}: {state} | "
            f"processed={status.get('numberRecordsProcessed', 0):,}"
        )

        if state == "JobComplete":
            return status

        if state in {"Failed", "Aborted"}:
            raise RuntimeError(
                status.get("errorMessage")
                or f"Bulk job ended with state {state}"
            )

        time.sleep(JOB_POLL_SECONDS)


def save_response_to_f(
    response: requests.Response,
    output_path: Path,
) -> None:
    with output_path.open("wb") as file:
        for block in response.iter_content(chunk_size=1024 * 1024):
            if block:
                file.write(block)


def read_csv_chunks(path: Path) -> Iterator[pd.DataFrame]:
    yield from pd.read_csv(
        path,
        dtype=str,
        keep_default_na=False,
        low_memory=False,
        chunksize=PANDAS_CHUNK_ROWS,
        encoding="utf-8-sig",
    )


def prepare_dataframe(
    dataframe: pd.DataFrame,
    object_name: str,
    run_id: int,
) -> pd.DataFrame:
    dataframe = dataframe.replace({"": None})
    dataframe["_etl_run_id"] = run_id
    dataframe["_etl_extracted_at_utc"] = utc_now_naive()
    dataframe["_etl_source_object"] = object_name
    return dataframe



def helper_id_table_name(table_name: str) -> str:
    """
    Build a SQL-safe helper table name in ctl for loaded Salesforce IDs.
    """
    base = f"loaded_{table_name}_ids"
    return base[:120]


def ensure_loaded_id_table(
    engine: Engine,
    table_name: str,
) -> str:
    """
    Build the loaded-ID helper without a large DISTINCT sort.

    A unique clustered index is created while the table is empty, then IDs are
    inserted with IGNORE_DUP_KEY so duplicates are skipped using low memory.
    """
    helper_table = helper_id_table_name(table_name)

    if table_exists(engine, CONTROL_SCHEMA, helper_table):
        return helper_table

    print(
        f"Building {CONTROL_SCHEMA}.{helper_table} from "
        f"{RAW_SCHEMA}.{table_name} using low-memory mode..."
    )

    index_name = f"IX_{helper_table}_Id"[:120]
    sql = f"""
    CREATE TABLE [{CONTROL_SCHEMA}].[{helper_table}]
    (
        [Id] varchar(18) NOT NULL
    );

    CREATE UNIQUE CLUSTERED INDEX [{index_name}]
        ON [{CONTROL_SCHEMA}].[{helper_table}]([Id])
        WITH
        (
            IGNORE_DUP_KEY = ON,
            MAXDOP = 1,
            SORT_IN_TEMPDB = OFF
        );

    INSERT INTO [{CONTROL_SCHEMA}].[{helper_table}] ([Id])
    SELECT CONVERT(varchar(18), [Id])
    FROM [{RAW_SCHEMA}].[{table_name}]
    WHERE [Id] IS NOT NULL;
    """

    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(sql)
    except Exception:
        # Remove an incomplete helper so the next run can rebuild it cleanly.
        with engine.begin() as connection:
            connection.exec_driver_sql(
                f"DROP TABLE IF EXISTS "
                f"[{CONTROL_SCHEMA}].[{helper_table}];"
            )
        raise

    return helper_table


def resume_staging_table_name(table_name: str) -> str:
    return f"{table_name}_resume_ids"[:120]


def prepare_resume_staging_table(
    engine: Engine,
    table_name: str,
    raw_columns: list[str],
) -> str:
    """
    Create a tiny staging table containing only Salesforce Id values.

    v7 staged every wide Salesforce column for every 250-row chunk. v8 stages
    only Id values, checks which IDs are missing, then inserts only those full
    records into raw. This greatly reduces SQL work and transaction count.
    """
    del raw_columns  # Kept in the signature for compatibility.
    staging_table = resume_staging_table_name(table_name)

    sql = f"""
    DROP TABLE IF EXISTS [{STAGING_SCHEMA}].[{staging_table}];

    CREATE TABLE [{STAGING_SCHEMA}].[{staging_table}]
    (
        [Id] varchar(18) NOT NULL
            CONSTRAINT [PK_{staging_table}] PRIMARY KEY
    );
    """

    with engine.begin() as connection:
        connection.exec_driver_sql(sql)

    return staging_table


def clean_pyodbc_value(value: Any) -> Any:
    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()

    # Convert numpy scalar values to ordinary Python values.
    item = getattr(value, "item", None)
    if callable(item) and not isinstance(value, (str, bytes)):
        try:
            return item()
        except (TypeError, ValueError):
            pass

    return value


def load_normal_chunk(
    engine: Engine,
    dataframe: pd.DataFrame,
    table_name: str,
    object_name: str,
    run_id: int,
    mode: str,
    first_chunk: bool,
    existing_columns: list[str] | None,
) -> int:
    dataframe = prepare_dataframe(dataframe, object_name, run_id)

    if mode == "Incremental":
        assert existing_columns is not None
        columns = [
            column for column in existing_columns
            if column in dataframe.columns
        ]
        dataframe = dataframe[columns]
        if_exists = "append"
    else:
        if_exists = "fail" if first_chunk else "append"

    dataframe.to_sql(
        name=table_name,
        schema=RAW_SCHEMA,
        con=engine,
        if_exists=if_exists,
        index=False,
        chunksize=SQL_CHUNK_SIZE,
    )

    return len(dataframe)



def load_missing_chunk(
    engine: Engine,
    dataframe: pd.DataFrame,
    object_name: str,
    table_name: str,
    helper_table: str,
    run_id: int,
    raw_columns: list[str],
) -> int:
    """
    Resume a partial object using an ID-only staging table.

    1. Stage only the current chunk's Salesforce IDs.
    2. Ask SQL Server which IDs are not in the loaded-ID helper.
    3. Filter the in-memory dataframe to those missing IDs.
    4. Insert only missing full rows into raw.
    5. Add the same IDs to the helper in the same transaction.
    """
    staging_table = resume_staging_table_name(table_name)

    dataframe = prepare_dataframe(
        dataframe,
        object_name,
        run_id,
    )

    insert_columns = [
        column for column in raw_columns
        if column in dataframe.columns
    ]

    if "Id" not in insert_columns:
        raise RuntimeError(
            f"{RAW_SCHEMA}.{table_name} does not have a usable Id column."
        )

    dataframe = dataframe[insert_columns].copy()

    id_values = (
        dataframe["Id"]
        .dropna()
        .astype(str)
        .drop_duplicates()
        .tolist()
    )

    if not id_values:
        return 0

    quoted_columns = ", ".join(
        quote_identifier(column) for column in insert_columns
    )
    placeholders = ", ".join("?" for _ in insert_columns)

    insert_raw_sql = (
        f"INSERT INTO [{RAW_SCHEMA}].[{table_name}] "
        f"({quoted_columns}) VALUES ({placeholders})"
    )

    raw_connection = engine.raw_connection()
    cursor = None

    try:
        cursor = raw_connection.cursor()
        cursor.fast_executemany = True

        cursor.execute(
            f"TRUNCATE TABLE "
            f"[{STAGING_SCHEMA}].[{staging_table}];"
        )

        cursor.executemany(
            f"INSERT INTO [{STAGING_SCHEMA}].[{staging_table}] ([Id]) "
            f"VALUES (?)",
            [(value,) for value in id_values],
        )

        cursor.execute(
            f"""
            SELECT staged.[Id]
            FROM [{STAGING_SCHEMA}].[{staging_table}] AS staged
            WHERE NOT EXISTS
            (
                SELECT 1
                FROM [{CONTROL_SCHEMA}].[{helper_table}] AS existing
                WHERE existing.[Id] = staged.[Id]
            );
            """
        )

        missing_ids = {
            str(row[0])
            for row in cursor.fetchall()
        }

        if not missing_ids:
            raw_connection.commit()
            return 0

        missing_dataframe = dataframe[
            dataframe["Id"].astype(str).isin(missing_ids)
        ]

        rows = [
            tuple(clean_pyodbc_value(value) for value in row)
            for row in missing_dataframe.itertuples(index=False, name=None)
        ]

        for batch_start in range(
            0,
            len(rows),
            RESUME_INSERT_BATCH_ROWS,
        ):
            cursor.executemany(
                insert_raw_sql,
                rows[
                    batch_start:
                    batch_start + RESUME_INSERT_BATCH_ROWS
                ],
            )

        cursor.execute(
            f"""
            INSERT INTO [{CONTROL_SCHEMA}].[{helper_table}] ([Id])
            SELECT staged.[Id]
            FROM [{STAGING_SCHEMA}].[{staging_table}] AS staged
            WHERE NOT EXISTS
            (
                SELECT 1
                FROM [{CONTROL_SCHEMA}].[{helper_table}] AS existing
                WHERE existing.[Id] = staged.[Id]
            );
            """
        )

        inserted = len(rows)
        raw_connection.commit()
        return inserted

    except Exception:
        raw_connection.rollback()
        raise

    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass
        raw_connection.close()


def process_bulk_results(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    engine: Engine,
    instance_url: str,
    api_version: str,
    job_id: str,
    object_name: str,
    table_name: str,
    run_id: int,
    mode: str,
    existing_columns: list[str] | None,
    helper_table: str | None,
) -> tuple[int, int]:
    locator: str | None = None
    page_number = 0
    chunk_number = 0
    rows_checked = 0
    rows_loaded = 0
    first_chunk = True

    while True:
        page_number += 1
        params: dict[str, Any] = {"maxRecords": BULK_MAX_RECORDS}
        if locator:
            params["locator"] = locator

        result_headers = {**headers, "Accept": "text/csv"}

        response = authorized_request(
            session,
            "GET",
            (
                f"{instance_url}/services/data/{api_version}/"
                f"jobs/query/{job_id}/results"
            ),
            result_headers,
            sf_config,
            params=params,
            stream=True,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )

        headers["Authorization"] = result_headers["Authorization"]

        if not response.ok:
            raise RuntimeError(
                f"Result download failed "
                f"({response.status_code}): {response.text}"
            )

        csv_path = TEMP_DIR / (
            f"{table_name}_{job_id}_page_{page_number}.csv"
        )

        try:
            save_response_to_f(response, csv_path)

            for dataframe in read_csv_chunks(csv_path):
                if dataframe.empty:
                    continue

                chunk_number += 1
                rows_checked += len(dataframe)

                if mode == "ResumeMissing":
                    assert existing_columns is not None
                    assert helper_table is not None
                    inserted = load_missing_chunk(
                        engine,
                        dataframe,
                        object_name,
                        table_name,
                        helper_table,
                        run_id,
                        existing_columns,
                    )
                else:
                    inserted = load_normal_chunk(
                        engine,
                        dataframe,
                        table_name,
                        object_name,
                        run_id,
                        mode,
                        first_chunk,
                        existing_columns,
                    )

                rows_loaded += inserted
                first_chunk = False

                if chunk_number == 1 or chunk_number % 10 == 0:
                    print(
                        f"Chunk {chunk_number}: checked={rows_checked:,} | "
                        f"missing rows loaded={rows_loaded:,}"
                    )

        finally:
            try:
                csv_path.unlink(missing_ok=True)
            except OSError:
                pass

        locator = response.headers.get("Sforce-Locator")
        if not locator or locator.lower() == "null":
            break

    return rows_checked, rows_loaded



def choose_mode(
    engine: Engine,
    object_name: str,
    table_name: str,
) -> str:
    """
    Decide the load strategy from SQL state and trusted control history.

    - Existing table + Succeeded run -> Incremental.
    - Existing table + no Succeeded run -> ResumeMissing.
    - Missing table -> Full.
    """
    exists = table_exists(engine, RAW_SCHEMA, table_name)

    if exists and latest_successful_run_id(engine, object_name) is not None:
        return "Incremental"

    if exists:
        return "ResumeMissing"

    return "Full"



def load_one_object(
    session: requests.Session,
    headers: dict[str, str],
    sf_config: dict[str, Any],
    engine: Engine,
    instance_url: str,
    api_version: str,
    object_name: str,
    table_name: str,
) -> None:
    all_fields, watermark_column = get_salesforce_metadata(
        session,
        headers,
        sf_config,
        instance_url,
        api_version,
        object_name,
    )

    mode = choose_mode(engine, object_name, table_name)
    existing_columns: list[str] | None = None
    helper_table: str | None = None
    lower_watermark: datetime | None = None

    if mode in {"Incremental", "ResumeMissing"}:
        existing_columns = get_table_columns(
            engine,
            RAW_SCHEMA,
            table_name,
        )

        audit_columns = {
            "_etl_run_id",
            "_etl_extracted_at_utc",
            "_etl_source_object",
        }
        existing_sf_columns = [
            column for column in existing_columns
            if column not in audit_columns
        ]

        fields = [
            field for field in existing_sf_columns
            if field in all_fields
        ]

        if "Id" not in fields:
            raise RuntimeError(
                f"Existing {RAW_SCHEMA}.{table_name} has no usable Id column."
            )

        if watermark_column not in fields:
            raise RuntimeError(
                f"Existing {RAW_SCHEMA}.{table_name} has no "
                f"{watermark_column} column."
            )

        if mode == "ResumeMissing":
            helper_table = ensure_loaded_id_table(
                engine,
                table_name,
            )
            prepare_resume_staging_table(
                engine,
                table_name,
                existing_columns,
            )
    else:
        fields = all_fields

    upper_watermark = get_source_upper_watermark(
        session,
        headers,
        sf_config,
        instance_url,
        api_version,
        object_name,
        watermark_column,
    )

    if upper_watermark is None:
        print(f"{object_name}: no Salesforce records.")
        return

    if mode == "Incremental":
        stored = get_watermark(engine, object_name)
        if stored and stored[0] == watermark_column:
            lower_watermark = stored[1]
        else:
            lower_watermark = derive_raw_watermark(
                engine,
                table_name,
                watermark_column,
            )

        if lower_watermark is None:
            # The table is being preserved; initialize it and skip a destructive reload.
            previous_run_id = latest_successful_run_id(engine, object_name)
            update_watermark(
                engine,
                object_name,
                watermark_column,
                upper_watermark,
                previous_run_id,
            )
            print(
                f"{object_name}: existing completed table preserved; "
                "watermark initialized."
            )
            return

    run_id = start_run(engine, object_name, mode)
    rows_checked = 0
    rows_loaded = 0

    print("\n" + "=" * 80)
    print(f"{object_name} -> {RAW_SCHEMA}.{table_name}")
    print(f"Mode: {mode}")
    print(f"ETL run ID: {run_id}")
    print(f"Fields: {len(fields)}")
    print(f"Watermark column: {watermark_column}")

    try:
        if mode == "Incremental":
            assert lower_watermark is not None

            print(f"Lower watermark: {lower_watermark}")
            print(f"Upper watermark: {upper_watermark}")

            if upper_watermark <= lower_watermark:
                print("No new or changed Salesforce records.")

                finish_run(engine, run_id, "Succeeded", 0, 0)
                update_watermark(
                    engine,
                    object_name,
                    watermark_column,
                    upper_watermark,
                    run_id,
                )
                return

            soql = (
                f"SELECT {', '.join(fields)} "
                f"FROM {object_name} "
                f"WHERE {watermark_column} > "
                f"{format_soql_datetime(lower_watermark)} "
                f"AND {watermark_column} <= "
                f"{format_soql_datetime(upper_watermark)}"
            )
        else:
            # Full and ResumeMissing read a stable snapshot up to upper watermark.
            soql = (
                f"SELECT {', '.join(fields)} "
                f"FROM {object_name} "
                f"WHERE {watermark_column} <= "
                f"{format_soql_datetime(upper_watermark)}"
            )

        job_id = create_bulk_job(
            session,
            headers,
            sf_config,
            instance_url,
            api_version,
            soql,
        )

        print(f"Created read-only Bulk API job: {job_id}")

        status = wait_for_bulk_job(
            session,
            headers,
            sf_config,
            instance_url,
            api_version,
            job_id,
        )

        print(
            "Salesforce extraction finished: "
            f"{status.get('numberRecordsProcessed', 0):,} records"
        )

        rows_checked, rows_loaded = process_bulk_results(
            session,
            headers,
            sf_config,
            engine,
            instance_url,
            api_version,
            job_id,
            object_name,
            table_name,
            run_id,
            mode,
            existing_columns,
            helper_table,
        )

        finish_run(
            engine,
            run_id,
            "Succeeded",
            rows_checked,
            rows_loaded,
        )

        update_watermark(
            engine,
            object_name,
            watermark_column,
            upper_watermark,
            run_id,
        )

        print(
            f"COMPLETED {object_name}: checked={rows_checked:,}, "
            f"loaded={rows_loaded:,}."
        )

    except Exception as error:
        finish_run(
            engine,
            run_id,
            "Failed",
            rows_checked,
            rows_loaded,
            str(error)[:4000],
        )
        print(f"FAILED {object_name}: {error}")
        raise


def main() -> int:
    started_at = time.time()

    try:
        config = load_config()
        session = build_session()
        engine = build_engine(config["sql_server"])

        ensure_database_objects(engine)

        access_token, instance_url = authenticate(
            session,
            config["salesforce"],
        )

        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        }

        print("Authentication succeeded.")
        print(f"Target database: {config['sql_server']['database']}")
        print(f"Temporary files: {TEMP_DIR}")
        print("Salesforce access: READ ONLY")
        print("OAuth token refresh: ENABLED for long-running jobs")
        print("SQL reflection-free staging: ENABLED")
        print("Optimized resume chunk size: 2,000 rows")
        print("Resume staging: Salesforce Id only")
        print("Completed objects are detected only from status='Succeeded'.")
        print("Any partial table will resume by missing Id; only missing tables use Full load.")

        succeeded: list[str] = []
        failed: list[tuple[str, str]] = []

        for object_name, table_name in OBJECTS.items():
            try:
                load_one_object(
                    session,
                    headers,
                    config["salesforce"],
                    engine,
                    instance_url,
                    config["salesforce"]["api_version"],
                    object_name,
                    table_name,
                )
                succeeded.append(object_name)

            except Exception as error:
                failed.append((object_name, str(error)))

        print("\n" + "=" * 80)
        print("FINAL SUMMARY")
        print(f"Succeeded/preserved: {len(succeeded)}")
        for object_name in succeeded:
            print(f"  OK   {object_name}")

        print(f"Failed: {len(failed)}")
        for object_name, error in failed:
            print(f"  FAIL {object_name}: {error}")

        print(
            f"Elapsed time: "
            f"{(time.time() - started_at) / 60:.1f} minutes"
        )

        return 1 if failed else 0

    except Exception as error:
        print(f"FATAL ERROR: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
