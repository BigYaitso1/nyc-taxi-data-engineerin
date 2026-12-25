
from datetime import datetime, date, timedelta
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowFailException


INITIAL_START_DATE = date(2023, 1, 1)

TAXI_TABLES = {
    'yellow': 'yellow_taxi_trips',
    'green': 'green_taxi_trips',
}


def run_ch_query(sql: str) -> str:
    ch_conn = BaseHook.get_connection('clickhouse_default')

    if not ch_conn.host:
        raise AirflowFailException(
            "Не указан адрес ClickHouse в Airflow Connection."
        )

    host = ch_conn.host
    port = ch_conn.port or 8123
    url = f"http://{host}:{port}/"

    headers = {
        'X-ClickHouse-User': ch_conn.login or 'default',
        'X-ClickHouse-Key': ch_conn.password or ''
    }

    response = requests.post(
        url,
        params={'database': ch_conn.schema or 'default'},
        data=sql.encode('utf-8'),
        headers=headers,
        timeout=600
    )

    if response.status_code != 200:
        raise AirflowFailException(
            f"Ошибка ClickHouse: {response.text}"
        )

    return response.text.strip()


def calculate_incremental_metrics(n_days: int, **context):

    dag_run = context.get('dag_run')

    if dag_run and dag_run.conf:
        n_days = dag_run.conf.get('n_days', n_days)

    try:
        n_days = int(n_days)
    except (TypeError, ValueError):
        raise AirflowFailException(
            "Параметр n_days должен быть целым числом."
        )

    if n_days <= 0:
        raise AirflowFailException(
            "Количество дней должно быть больше нуля."
        )

    print(f"Расчёт метрик за {n_days} дней.")

    pg_hook = PostgresHook(
        postgres_conn_id='postgres_default'
    )

    for taxi_type, source_table in TAXI_TABLES.items():

        print(f"Обработка типа такси: {taxi_type}")

        # 1. Получаем последнюю дату в финальной таблице
        last_metrics_res = run_ch_query(
            f"""
            SELECT
                count(),
                max(date)
            FROM default.daily_taxi_metrics
            WHERE taxi_type = '{taxi_type}'
            FORMAT TabSeparated
            """
        )

        parts = last_metrics_res.split('\t')

        metrics_count = int(parts[0])

        if metrics_count == 0:
            start_date = INITIAL_START_DATE

            print(
                f"{taxi_type}: таблица метрик пуста. "
                f"Начинаем с {start_date}."
            )
        else:
            last_metrics_date = datetime.strptime(
                parts[1],
                "%Y-%m-%d"
            ).date()

            start_date = last_metrics_date + timedelta(days=1)

        # 2. Получаем максимальную дату в исходной таблице
        max_raw_res = pg_hook.get_first(
            f"""
            SELECT max(pickup_datetime)::date
            FROM public.{source_table}
            """
        )

        max_raw_date = max_raw_res[0] if max_raw_res else None

        if max_raw_date is None:
            raise AirflowFailException(
                f"В PostgreSQL нет данных для {taxi_type}."
            )

        print(
            f"{taxi_type}: последняя дата исходных данных "
            f"{max_raw_date}."
        )

        # 3. Проверяем доступность N дней
        target_end_date = (
            start_date + timedelta(days=n_days - 1)
        )

        print(
            f"{taxi_type}: период расчёта "
            f"{start_date} — {target_end_date}."
        )

        if target_end_date > max_raw_date:
            raise AirflowFailException(
                f"{taxi_type}: недостаточно исходных данных. "
                f"Требуется {target_end_date}, "
                f"последняя доступная дата — {max_raw_date}."
            )

        # 4. Рассчитываем метрики по дням
        current_date = start_date

        while current_date <= target_end_date:

            next_date = current_date + timedelta(days=1)

            print(
                f"{taxi_type}: расчёт за {current_date}."
            )

            result = pg_hook.get_first(
                f"""
                SELECT
                    count(*),
                    coalesce(sum(total_amount), 0),
                    coalesce(avg(fare_amount), 0),
                    coalesce(avg(trip_distance), 0),
                    coalesce(avg(tip_amount), 0)
                FROM public.{source_table}
                WHERE pickup_datetime >= %s
                  AND pickup_datetime < %s
                  AND trip_distance > 0
                  AND total_amount > 0
                  AND (
                      EXTRACT(EPOCH FROM dropoff_datetime)
                      - EXTRACT(EPOCH FROM pickup_datetime)
                  ) BETWEEN 120 AND 18000
                  AND (
                      trip_distance /
                      (
                          (
                              EXTRACT(EPOCH FROM dropoff_datetime)
                              - EXTRACT(EPOCH FROM pickup_datetime)
                          ) / 3600.0
                      )
                  ) BETWEEN 2.0 AND 80.0
                """,
                parameters=(current_date, next_date)
            )

            trips = int(result[0] or 0)
            revenue = float(result[1] or 0)
            avg_fare = float(result[2] or 0)
            avg_distance = float(result[3] or 0)
            avg_tip = float(result[4] or 0)

            print(
                f"Тип: {taxi_type}, "
                f"поездок: {trips}, "
                f"выручка: {revenue}, "
                f"средний тариф: {avg_fare}, "
                f"средняя дистанция: {avg_distance}, "
                f"средние чаевые: {avg_tip}"
            )

            # 5. Удаляем предыдущие метрики за этот день
            delete_sql = f"""
                ALTER TABLE default.daily_taxi_metrics
                DELETE WHERE date = '{current_date}'
                  AND taxi_type = '{taxi_type}'
                SETTINGS mutations_sync = 1
            """

            run_ch_query(delete_sql)

            # 6. Записываем обновлённые метрики
            insert_sql = f"""
                INSERT INTO default.daily_taxi_metrics
                (
                    date,
                    taxi_type,
                    trip_count,
                    total_revenue,
                    avg_fare,
                    avg_distance,
                    avg_tip
                )
                VALUES
                (
                    '{current_date}',
                    '{taxi_type}',
                    {trips},
                    {revenue},
                    {avg_fare},
                    {avg_distance},
                    {avg_tip}
                )
            """

            run_ch_query(insert_sql)

            print(
                f"{taxi_type}: метрики за {current_date} "
                f"успешно записаны."
            )

            current_date += timedelta(days=1)

        print(
            f"{taxi_type}: расчёт завершён за {n_days} дней."
        )

    print("Расчёт метрик для Yellow и Green завершён.")


default_args = {
    'owner': 'seva',
    'start_date': datetime(2026, 7, 1),
}

with DAG(
    dag_id='incremental_n_days_metrics_processor',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description='Инкрементальный расчёт ежедневных метрик Yellow и Green',
) as dag:

    process_metrics_task = PythonOperator(
        task_id='calculate_n_days_metrics',
        python_callable=calculate_incremental_metrics,
        op_kwargs={'n_days': 5}
    )
