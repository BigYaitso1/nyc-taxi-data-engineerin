
from datetime import datetime, timedelta
import hashlib
import logging
import re

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

from clickhouse_driver import Client


# ============================================================
# 1. НАСТРОЙКИ
# ============================================================

BATCH_SIZE = 50_000

POSTGRES_CONN_ID = "postgres_default"
CLICKHOUSE_CONN_ID = "clickhouse_default"

CLICKHOUSE_DATABASE = "nyc_taxi_analytics"
CLICKHOUSE_TARGET_TABLE = "fact_taxi_trips"

SOURCE_TABLES = {
    "yellow": "yellow_taxi_trips",
    "green": "green_taxi_trips",
}


# ============================================================
# 2. ПОДКЛЮЧЕНИЕ К CLICKHOUSE
# ============================================================

def get_clickhouse_client():
    """
    Создаёт подключение к ClickHouse
    на основании Airflow Connection.
    """

    connection = BaseHook.get_connection(
        CLICKHOUSE_CONN_ID
    )

    client = Client(
        host=connection.host,
        port=connection.port or 9000,
        user=connection.login,
        password=connection.password,
        database=CLICKHOUSE_DATABASE,
        connect_timeout=10,
    )

    return client


# ============================================================
# 3. ПОЛУЧЕНИЕ КОЛИЧЕСТВА ИСХОДНЫХ СТРОК
# ============================================================

def get_source_row_counts(pg_conn):
    """
    Получает количество строк Yellow и Green
    в рамках одной транзакции PostgreSQL.
    """

    row_counts = {}

    cursor = pg_conn.cursor()

    try:
        for service_type, table_name in SOURCE_TABLES.items():

            sql = f"""
                SELECT COUNT(*)
                FROM {table_name}
            """

            cursor.execute(sql)

            count = cursor.fetchone()[0]

            row_counts[service_type] = count

            logging.info(
                "PostgreSQL table %s contains %s rows",
                table_name,
                count,
            )

    finally:
        cursor.close()

    total_rows = sum(row_counts.values())

    logging.info(
        "Total source rows: %s",
        total_rows,
    )

    return row_counts


# ============================================================
# 4. ПЕРЕНОС ОДНОЙ ТАБЛИЦЫ
# ============================================================

def transfer_table(
    pg_conn,
    ch_client,
    service_type,
    table_name,
    staging_table,
):
    """
    Переносит данные одной таблицы PostgreSQL
    в staging-таблицу ClickHouse порциями.
    """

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

    # Учитываем различия схем Yellow и Green.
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
    """

    cursor = pg_conn.cursor(
        name=f"cursor_{service_type}"
    )

    try:

        cursor.itersize = BATCH_SIZE

        cursor.execute(select_sql)

        insert_sql = f"""
            INSERT INTO
                {CLICKHOUSE_DATABASE}.{staging_table}
            (
                service_type,
                {", ".join(columns)}
            )
            VALUES
        """

        transferred_rows = 0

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
                "%s: transferred %s rows",
                service_type,
                transferred_rows,
            )

        logging.info(
            "%s transfer completed: %s rows",
            service_type,
            transferred_rows,
        )

        return transferred_rows

    finally:
        cursor.close()


# ============================================================
# 5. ГЛАВНАЯ ФУНКЦИЯ ПЕРЕНОСА
# ============================================================

def transfer_all_data(run_id, **context):
    """
    Выполняет полный перенос Yellow и Green
    из PostgreSQL в ClickHouse.

    Новая версия данных сначала загружается
    во временную таблицу.

    После проверки выполняется EXCHANGE TABLES.
    """

    pg_hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    pg_conn = None
    ch_client = None

    # Формируем уникальное имя staging-таблицы
    safe_run_id = re.sub(
        r"[^a-zA-Z0-9_]",
        "_",
        run_id,
    )[:30]

    run_hash = hashlib.sha1(
        run_id.encode("utf-8")
    ).hexdigest()[:10]

    staging_table = (
        f"fact_taxi_trips_stg_{safe_run_id}_{run_hash}"
    )

    staging_full_name = (
        f"{CLICKHOUSE_DATABASE}.{staging_table}"
    )

    try:

        # ----------------------------------------------------
        # 5.1. Подключения
        # ----------------------------------------------------

        pg_conn = pg_hook.get_conn()

        # Используем единый согласованный снимок PostgreSQL.
        # Так количество строк и сами данные относятся
        # к одному состоянию исходных таблиц.
        pg_conn.set_session(
            isolation_level="REPEATABLE READ",
            readonly=True,
        )

        ch_client = get_clickhouse_client()

        logging.info(
            "Connections established successfully"
        )

        # ----------------------------------------------------
        # 5.2. Получаем ожидаемое количество строк
        # ----------------------------------------------------

        source_counts = get_source_row_counts(
            pg_conn
        )

        expected_total = sum(
            source_counts.values()
        )

        logging.info(
            "Expected total rows: %s",
            expected_total,
        )

        # ----------------------------------------------------
        # 5.3. Создаём staging-таблицу
        # ----------------------------------------------------

        # Удаляем остатки staging от предыдущей попытки
        ch_client.execute(
            f"DROP TABLE IF EXISTS {staging_full_name}"
        )

        # Создаём новую таблицу по актуальной структуре
        ch_client.execute(
            f"""
            CREATE TABLE {staging_full_name}
            AS {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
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

        logging.info(
            "New staging table created: %s",
            staging_full_name,
        )

        # ----------------------------------------------------
        # 5.4. Переносим Yellow и Green
        # ----------------------------------------------------

        transferred_counts = {}

        for service_type, table_name in SOURCE_TABLES.items():

            transferred = transfer_table(
                pg_conn=pg_conn,
                ch_client=ch_client,
                service_type=service_type,
                table_name=table_name,
                staging_table=staging_table,
            )

            transferred_counts[service_type] = transferred

        # Сравниваем количество прочитанных строк
        # с количеством строк в исходных таблицах.
        for service_type, expected_count in source_counts.items():

            transferred_count = transferred_counts.get(
                service_type,
                0,
            )

            if transferred_count != expected_count:

                raise ValueError(
                    f"{service_type}: expected "
                    f"{expected_count} rows, transferred "
                    f"{transferred_count}"
                )

        # Завершаем транзакцию чтения PostgreSQL.
        pg_conn.commit()

        # ----------------------------------------------------
        # 5.5. Проверяем данные в ClickHouse
        # ----------------------------------------------------

        actual_counts = dict(
            ch_client.execute(
                f"""
                SELECT
                    service_type,
                    count()
                FROM {staging_full_name}
                GROUP BY service_type
                """
            )
        )

        for service_type, expected_count in source_counts.items():

            actual_count = actual_counts.get(
                service_type,
                0,
            )

            if actual_count != expected_count:

                raise ValueError(
                    f"{service_type}: expected "
                    f"{expected_count} rows in ClickHouse, "
                    f"got {actual_count}"
                )

        actual_total = sum(
            actual_counts.values()
        )

        if actual_total != expected_total:

            raise ValueError(
                f"Total row count mismatch: "
                f"expected {expected_total}, "
                f"got {actual_total}"
            )

        logging.info(
            "Validation successful: %s rows",
            actual_total,
        )

        # ----------------------------------------------------
        # 5.6. Атомарно публикуем новую версию
        # ----------------------------------------------------

        ch_client.execute(
            f"""
            EXCHANGE TABLES
                {CLICKHOUSE_DATABASE}.{CLICKHOUSE_TARGET_TABLE}
            AND
                {staging_full_name}
            """
        )

        logging.info(
            "Table exchange completed successfully"
        )

        # После обмена staging содержит старую версию
        # основной таблицы. Удаляем её после публикации.
        ch_client.execute(
            f"DROP TABLE IF EXISTS {staging_full_name}"
        )

        logging.info(
            "Old table version removed"
        )

        logging.info(
            "DATA TRANSFER COMPLETED SUCCESSFULLY"
        )

    except Exception:

        if pg_conn is not None:
            pg_conn.rollback()

        logging.exception(
            "Data transfer failed"
        )

        raise

    finally:

        if pg_conn is not None:
            pg_conn.close()

        if ch_client is not None:
            ch_client.disconnect()


# ============================================================
# 6. ОПИСАНИЕ DAG
# ============================================================

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="postgres_to_clickhouse_nyc",
    description="Transfer NYC Taxi data from PostgreSQL to ClickHouse",

    start_date=datetime(2026, 12, 14),

    schedule=None,
    catchup=False,

    default_args=default_args,

    max_active_runs=1,
    max_active_tasks=1,

    tags=[
        "nyc_taxi",
        "postgres",
        "clickhouse",
        "etl",
    ],

) as dag:

    transfer_task = PythonOperator(
        task_id="transfer_yellow_green_to_clickhouse",

        python_callable=transfer_all_data,

        execution_timeout=timedelta(hours=6),
    )
