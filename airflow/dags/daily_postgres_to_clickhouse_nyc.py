
from datetime import datetime, timedelta, date
import logging
import uuid

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

from clickhouse_driver import Client


# ============================================================
# 1. SETTINGS
# ============================================================

BATCH_SIZE = 50_000

POSTGRES_CONN_ID = "postgres_default"
CLICKHOUSE_CONN_ID = "clickhouse_default"

CLICKHOUSE_DATABASE = "nyc_taxi_analytics"
CLICKHOUSE_TARGET_TABLE = "fact_taxi_trips"
CLICKHOUSE_CONTROL_TABLE = "etl_load_control"

SOURCE_TABLES = {
    "yellow": "yellow_taxi_trips",
    "green": "green_taxi_trips",
}


# ============================================================
# 2. CLICKHOUSE CONNECTION
# ============================================================

def get_clickhouse_client():

    connection = BaseHook.get_connection(
        CLICKHOUSE_CONN_ID
    )

    return Client(
        host=connection.host,
        port=9000,
        user=connection.login,
        password=connection.password,
        database=CLICKHOUSE_DATABASE,
        connect_timeout=10,
    )


# ============================================================
# 3. LOAD CONTROL
# ============================================================

def write_load_status(
    ch_client,
    service_type,
    load_date,
    status,
    expected_rows,
    loaded_rows,
    attempt_id,
    error_message="",
):

    ch_client.execute(
        f"""
            INSERT INTO
                {CLICKHOUSE_DATABASE}.{CLICKHOUSE_CONTROL_TABLE}
            (
                service_type,
                load_date,
                status,
                rows_expected,
                rows_loaded,
                started_at,
                completed_at,
                error_message,
                attempt_id
            )
            VALUES
        """,
        [
            (
                service_type,
                load_date,
                status,
                expected_rows,
                loaded_rows,
                datetime.utcnow(),
                datetime.utcnow(),
                error_message,
                attempt_id,
            )
        ],
    )


def get_unfinished_date(ch_client, service_type):

    query = f"""
        SELECT load_date
        FROM
        (
            SELECT
                load_date,
                argMax(status, started_at) AS latest_status
            FROM
                {CLICKHOUSE_DATABASE}.{CLICKHOUSE_CONTROL_TABLE}
            WHERE service_type = %(service_type)s
            GROUP BY load_date
        )
        WHERE latest_status IN ('pending', 'failed')
        ORDER BY load_date
        LIMIT 1
    """

    result = ch_client.execute(
        query,
        {"service_type": service_type},
    )

    return result[0][0] if result else None


# ============================================================
# 4. LAST LOADED DATE IN CLICKHOUSE
# ============================================================

def get_last_loaded_date(ch_client, service_type):

    query = f"""
        SELECT max(toDate(pickup_datetime))
        FROM
            {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
        WHERE service_type = %(service_type)s
    """

    result = ch_client.execute(
        query,
        {"service_type": service_type},
    )

    return result[0][0]


# ============================================================
# 5. FIND NEXT DATE IN POSTGRESQL
# ============================================================

def get_next_source_date(
    pg_conn,
    table_name,
    last_date,
):

    cursor = pg_conn.cursor()

    try:

        if last_date is None:

            query = f"""
                SELECT MIN(
                    (pickup_datetime AT TIME ZONE 'UTC')::date
                )
                FROM {table_name}
            """

            cursor.execute(query)

        else:

            query = f"""
                SELECT MIN(
                    (pickup_datetime AT TIME ZONE 'UTC')::date
                )
                FROM {table_name}
                WHERE
                    (pickup_datetime AT TIME ZONE 'UTC')::date
                    > %s
            """

            cursor.execute(
                query,
                (last_date,),
            )

        return cursor.fetchone()[0]

    finally:
        cursor.close()


# ============================================================
# 6. COUNT SOURCE ROWS FOR ONE DAY
# ============================================================

def get_source_day_count(
    pg_conn,
    table_name,
    load_date,
):

    cursor = pg_conn.cursor()

    try:

        query = f"""
            SELECT COUNT(*)
            FROM {table_name}
            WHERE
                pickup_datetime >=
                    (%s::date::timestamp AT TIME ZONE 'UTC')
                AND pickup_datetime <
                    ((%s::date + INTERVAL '1 day')
                    AT TIME ZONE 'UTC')
        """

        cursor.execute(
            query,
            (load_date, load_date),
        )

        return cursor.fetchone()[0]

    finally:
        cursor.close()


# ============================================================
# 7. TRANSFER ONE DAY TO STAGING
# ============================================================

def transfer_day_to_staging(
    pg_conn,
    ch_client,
    service_type,
    table_name,
    load_date,
    staging_table,
):

    columns = [
        "vendorid",
        "pickup_datetime",
        "dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "ratecodeid",
        "store_and_fwd_flag",
        "pulocationid",
        "dolocationid",
        "payment_type",
        "fare_amount",
        "extra",
        "mta_tax",
        "tip_amount",
        "tolls_amount",
        "improvement_surcharge",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
        "ehail_fee",
        "trip_type",
        "source_file",
    ]

    if service_type == "yellow":

        missing_columns = {
            "ehail_fee",
            "trip_type",
        }

    else:

        missing_columns = {
            "airport_fee",
        }

    select_columns = [
        (
            f"NULL AS {column}"
            if column in missing_columns
            else column
        )
        for column in columns
    ]

    select_sql = f"""
        SELECT {", ".join(select_columns)}
        FROM {table_name}
        WHERE
            pickup_datetime >=
                (%s::date::timestamp AT TIME ZONE 'UTC')
            AND pickup_datetime <
                ((%s::date + INTERVAL '1 day')
                AT TIME ZONE 'UTC')
        ORDER BY pickup_datetime
    """

    cursor = pg_conn.cursor(
        name=f"daily_{service_type}_{load_date:%Y%m%d}"
    )

    transferred_rows = 0

    try:

        cursor.itersize = BATCH_SIZE

        cursor.execute(
            select_sql,
            (load_date, load_date),
        )

        insert_sql = f"""
            INSERT INTO
                {CLICKHOUSE_DATABASE}.{staging_table}
            (
                service_type,
                {", ".join(columns)}
            )
            VALUES
        """

        while True:

            rows = cursor.fetchmany(BATCH_SIZE)

            if not rows:
                break

            batch = [
                (service_type, *row)
                for row in rows
            ]

            ch_client.execute(
                insert_sql,
                batch,
            )

            transferred_rows += len(batch)

            logging.info(
                "%s %s: transferred %s rows",
                service_type,
                load_date,
                transferred_rows,
            )

        return transferred_rows

    finally:
        cursor.close()


# ============================================================
# 8. PROCESS ONE SERVICE AND ONE DAY
# ============================================================

def process_service_day(
    pg_conn,
    ch_client,
    service_type,
    table_name,
    load_date,
):

    attempt_id = str(uuid.uuid4())

    expected_rows = get_source_day_count(
        pg_conn,
        table_name,
        load_date,
    )

    day_start = f"{load_date.isoformat()} 00:00:00"

    next_day = load_date + timedelta(days=1)

    day_end = f"{next_day.isoformat()} 00:00:00"

    # --------------------------------------------------------
    # CASE 1: NO ROWS LEFT IN POSTGRESQL
    # --------------------------------------------------------

    if expected_rows == 0:

        logging.info(
            "%s %s: no source rows. Removing old data.",
            service_type,
            load_date,
        )

        ch_client.execute(
            f"""
                ALTER TABLE
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                DELETE WHERE
                    service_type = '{service_type}'
                    AND pickup_datetime >=
                        toDateTime64('{day_start}', 6, 'UTC')
                    AND pickup_datetime <
                        toDateTime64('{day_end}', 6, 'UTC')
                SETTINGS mutations_sync = 1
            """
        )

        remaining_rows = ch_client.execute(
            f"""
                SELECT count()
                FROM
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                WHERE
                    service_type = %(service_type)s
                    AND pickup_datetime >=
                        toDateTime64(%(day_start)s, 6, 'UTC')
                    AND pickup_datetime <
                        toDateTime64(%(day_end)s, 6, 'UTC')
            """,
            {
                "service_type": service_type,
                "day_start": day_start,
                "day_end": day_end,
            },
        )[0][0]

        if remaining_rows != 0:

            raise ValueError(
                f"Expected 0 rows after deletion, "
                f"got {remaining_rows}"
            )

        write_load_status(
            ch_client,
            service_type,
            load_date,
            "success",
            0,
            0,
            attempt_id,
        )

        logging.info(
            "%s %s: SUCCESS, old data removed",
            service_type,
            load_date,
        )

        return

    # --------------------------------------------------------
    # CASE 2: DATA EXISTS IN POSTGRESQL
    # --------------------------------------------------------

    loaded_rows = 0

    staging_table = (
        f"daily_stg_{service_type}_"
        f"{load_date:%Y%m%d}_"
        f"{attempt_id.replace('-', '')[:12]}"
    )

    staging_full_name = (
        f"{CLICKHOUSE_DATABASE}.{staging_table}"
    )

    write_load_status(
        ch_client,
        service_type,
        load_date,
        "pending",
        expected_rows,
        0,
        attempt_id,
    )

    try:

        logging.info(
            "%s %s: starting load of %s rows",
            service_type,
            load_date,
            expected_rows,
        )

        # Create separate staging table for this attempt.

        ch_client.execute(
            f"""
                CREATE TABLE {staging_full_name}
                AS
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                ENGINE = MergeTree
                PARTITION BY toYYYYMM(pickup_datetime)
                ORDER BY
                (
                    pickup_datetime,
                    service_type,
                    pulocationid
                )
            """
        )

        # Transfer source data.

        loaded_rows = transfer_day_to_staging(
            pg_conn=pg_conn,
            ch_client=ch_client,
            service_type=service_type,
            table_name=table_name,
            load_date=load_date,
            staging_table=staging_table,
        )

        if loaded_rows != expected_rows:

            raise ValueError(
                f"Source count mismatch: expected "
                f"{expected_rows}, loaded {loaded_rows}"
            )

        # Validate staging.

        staging_count = ch_client.execute(
            f"""
                SELECT count()
                FROM {staging_full_name}
                WHERE service_type = %(service_type)s
            """,
            {"service_type": service_type},
        )[0][0]

        if staging_count != expected_rows:

            raise ValueError(
                f"Staging count mismatch: expected "
                f"{expected_rows}, got {staging_count}"
            )

        # Remove old version of this service/day.

        ch_client.execute(
            f"""
                ALTER TABLE
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                DELETE WHERE
                    service_type = '{service_type}'
                    AND pickup_datetime >=
                        toDateTime64('{day_start}', 6, 'UTC')
                    AND pickup_datetime <
                        toDateTime64('{day_end}', 6, 'UTC')
                SETTINGS mutations_sync = 1
            """
        )

        # Publish validated data.

        ch_client.execute(
            f"""
                INSERT INTO
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                SELECT *
                FROM {staging_full_name}
            """
        )

        # Validate final target.

        target_count = ch_client.execute(
            f"""
                SELECT count()
                FROM
                    {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
                WHERE
                    service_type = %(service_type)s
                    AND pickup_datetime >=
                        toDateTime64(%(day_start)s, 6, 'UTC')
                    AND pickup_datetime <
                        toDateTime64(%(day_end)s, 6, 'UTC')
            """,
            {
                "service_type": service_type,
                "day_start": day_start,
                "day_end": day_end,
            },
        )[0][0]

        if target_count != expected_rows:

            raise ValueError(
                f"Target count mismatch: expected "
                f"{expected_rows}, got {target_count}"
            )

        write_load_status(
            ch_client,
            service_type,
            load_date,
            "success",
            expected_rows,
            target_count,
            attempt_id,
        )

        logging.info(
            "%s %s: SUCCESS, %s rows",
            service_type,
            load_date,
            target_count,
        )

    except Exception as error:

        write_load_status(
            ch_client,
            service_type,
            load_date,
            "failed",
            expected_rows,
            loaded_rows,
            attempt_id,
            str(error)[:1000],
        )

        logging.exception(
            "%s %s: daily load failed",
            service_type,
            load_date,
        )

        raise

    finally:

        ch_client.execute(
            f"DROP TABLE IF EXISTS {staging_full_name}"
        )


# ============================================================
# 9. MAIN TRANSFER
# ============================================================

def daily_incremental_transfer(**context):

    pg_hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    pg_conn = None
    ch_client = None

    try:

        pg_conn = pg_hook.get_conn()

        pg_conn.set_session(
            isolation_level="REPEATABLE READ",
            readonly=True,
        )

        ch_client = get_clickhouse_client()

        dag_run = context.get("dag_run")

        dag_conf = (
            dag_run.conf
            if dag_run and dag_run.conf
            else {}
        )

        requested_dates = dag_conf.get(
            "requested_dates"
        )

        logging.info(
            "Daily incremental transfer started"
        )

        processed_days = 0

        # ====================================================
        # EVENT MODE
        # ====================================================

        if requested_dates:

            logging.info(
                "Event mode: processing requested dates"
            )

            table_to_service = {
                table_name: service_type
                for service_type, table_name
                in SOURCE_TABLES.items()
            }

            normalized_dates = set()

            for event in requested_dates:

                table_name = event["table_name"]

                load_date = date.fromisoformat(
                    event["load_date"]
                )

                if table_name not in table_to_service:

                    raise ValueError(
                        f"Unknown source table: {table_name}"
                    )

                service_type = table_to_service[
                    table_name
                ]

                normalized_dates.add(
                    (
                        service_type,
                        table_name,
                        load_date,
                    )
                )

            for service_type, table_name, load_date in sorted(
                normalized_dates,
                key=lambda item: (item[0], item[2]),
            ):

                logging.info(
                    "Event load: %s %s",
                    service_type,
                    load_date,
                )

                process_service_day(
                    pg_conn=pg_conn,
                    ch_client=ch_client,
                    service_type=service_type,
                    table_name=table_name,
                    load_date=load_date,
                )

                processed_days += 1

        # ====================================================
        # NORMAL DAILY MODE
        # ====================================================

        else:

            logging.info(
                "Scheduled mode: searching for new dates"
            )

            for service_type, table_name in SOURCE_TABLES.items():

                # First priority: retry unfinished dates.

                load_date = get_unfinished_date(
                    ch_client,
                    service_type,
                )

                if load_date is not None:

                    logging.info(
                        "%s: retrying unfinished date %s",
                        service_type,
                        load_date,
                    )

                else:

                    last_loaded_date = get_last_loaded_date(
                        ch_client,
                        service_type,
                    )

                    load_date = get_next_source_date(
                        pg_conn,
                        table_name,
                        last_loaded_date,
                    )

                if load_date is None:

                    logging.info(
                        "%s: no new dates to load",
                        service_type,
                    )

                    continue

                process_service_day(
                    pg_conn=pg_conn,
                    ch_client=ch_client,
                    service_type=service_type,
                    table_name=table_name,
                    load_date=load_date,
                )

                processed_days += 1

        pg_conn.commit()

        logging.info(
            "Daily transfer finished. "
            "Processed service days: %s",
            processed_days,
        )

    except Exception:

        if pg_conn is not None:
            pg_conn.rollback()

        logging.exception(
            "Daily incremental transfer failed"
        )

        raise

    finally:

        if pg_conn is not None:
            pg_conn.close()

        if ch_client is not None:
            ch_client.disconnect()


# ============================================================
# 10. DAG DEFINITION
# ============================================================

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="daily_postgres_to_clickhouse_nyc",

    description=(
        "Daily incremental transfer "
        "from PostgreSQL to ClickHouse "
        "with event-based date reprocessing"
    ),

    start_date=datetime(2026, 12, 14),

    schedule="0 2 * * *",

    catchup=False,

    default_args=default_args,

    max_active_runs=1,
    max_active_tasks=1,

    tags=[
        "nyc_taxi",
        "postgres",
        "clickhouse",
        "incremental",
    ],

) as dag:

    daily_transfer_task = PythonOperator(
        task_id="daily_incremental_transfer",

        python_callable=daily_incremental_transfer,

        execution_timeout=timedelta(hours=2),
    )
