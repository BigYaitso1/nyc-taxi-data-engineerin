
from datetime import datetime, timezone
import json
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowFailException


SOURCE_TABLE = "nyc_taxi_analytics.fact_taxi_trips"
LOG_TABLE = "nyc_taxi_analytics.data_quality_logs"


def run_ch_query(sql: str) -> str:
    ch_conn = BaseHook.get_connection("clickhouse_default")

    if not ch_conn.host:
        raise AirflowFailException(
            "Не указан адрес ClickHouse в Airflow Connection."
        )

    host = ch_conn.host
    port = ch_conn.port or 8123
    url = f"http://{host}:{port}/"

    headers = {
        "X-ClickHouse-User": ch_conn.login or "default",
        "X-ClickHouse-Key": ch_conn.password or ""
    }

    response = requests.post(
        url,
        params={
            "database": ch_conn.schema or "default"
        },
        data=sql.encode("utf-8"),
        headers=headers,
        timeout=600
    )

    if response.status_code != 200:
        raise AirflowFailException(
            f"Ошибка ClickHouse: {response.text}"
        )

    return response.text.strip()


def create_logs_table():
    sql = f"""
    CREATE TABLE IF NOT EXISTS {LOG_TABLE}
    (
        run_id String,
        check_time DateTime64(3, 'UTC'),
        dataset String,
        check_name String,
        status LowCardinality(String),
        failed_rows UInt64,
        total_rows UInt64,
        details String
    )
    ENGINE = MergeTree
    PARTITION BY toYYYYMM(check_time)
    ORDER BY (check_time, run_id, check_name)
    """

    run_ch_query(sql)

    print("Таблица логов качества данных проверена.")


def check_data_quality(**context):

    print("Проверка качества финального датасета началась.")

    create_logs_table()

    # Получаем общее количество строк и результаты проверок.
    sql = f"""
    SELECT
        count(),
        countIf(service_type NOT IN ('yellow', 'green')),
        countIf(empty(source_file)),
        countIf(dropoff_datetime <= pickup_datetime),
        countIf(
            isNotNull(trip_distance)
            AND trip_distance < 0
        )
    FROM {SOURCE_TABLE}
    FORMAT TabSeparated
    """

    result = run_ch_query(sql)

    values = result.split("\t")

    total_rows = int(values[0])

    checks = [
        {
            "name": "dataset_not_empty",
            "failed_rows": 1 if total_rows == 0 else 0,
            "details": "Финальный датасет должен содержать хотя бы одну строку."
        },
        {
            "name": "valid_service_type",
            "failed_rows": int(values[1]),
            "details": "Проверка допустимых типов такси: yellow, green."
        },
        {
            "name": "non_empty_source_file",
            "failed_rows": int(values[2]),
            "details": "Проверка заполненности source_file."
        },
        {
            "name": "valid_trip_datetime",
            "failed_rows": int(values[3]),
            "details": "Время окончания поездки должно быть позже времени начала."
        },
        {
            "name": "non_negative_trip_distance",
            "failed_rows": int(values[4]),
            "details": "Дистанция поездки не должна быть отрицательной."
        }
    ]

    run_id = context["run_id"]

    check_time = datetime.now(timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S.%f"
    )[:-3]

    log_rows = []

    for check in checks:

        failed_rows = check["failed_rows"]

        status = "PASS" if failed_rows == 0 else "FAIL"

        print(
            f"Проверка: {check['name']}; "
            f"статус: {status}; "
            f"проблемных строк: {failed_rows}; "
            f"всего строк: {total_rows}"
        )

        log_rows.append({
            "run_id": run_id,
            "check_time": check_time,
            "dataset": SOURCE_TABLE,
            "check_name": check["name"],
            "status": status,
            "failed_rows": failed_rows,
            "total_rows": total_rows,
            "details": check["details"]
        })

    # Записываем все результаты в ClickHouse.
    insert_sql = (
        f"INSERT INTO {LOG_TABLE} FORMAT JSONEachRow\n"
        + "\n".join(
            json.dumps(row, ensure_ascii=False)
            for row in log_rows
        )
    )

    run_ch_query(insert_sql)

    passed = sum(
        1 for check in checks
        if check["failed_rows"] == 0
    )

    failed = len(checks) - passed

    print("Проверка качества данных завершена.")
    print(f"Всего проверок: {len(checks)}")
    print(f"Успешных проверок: {passed}")
    print(f"Проверок с ошибками: {failed}")
    print(f"Общее количество строк: {total_rows}")
    print("Результаты записаны в data_quality_logs.")


default_args = {
    "owner": "seva",
    "start_date": datetime(2026, 12, 25),
}

with DAG(
    dag_id="fact_taxi_data_quality_dag",
    default_args=default_args,
    schedule_interval="0 * * * *",
    catchup=False,
    description="Ежечасная проверка качества финального датасета NYC Taxi",
    tags=["nyc_taxi", "data_quality"],
) as dag:

    quality_check_task = PythonOperator(
        task_id="check_fact_taxi_data_quality",
        python_callable=check_data_quality
    )
