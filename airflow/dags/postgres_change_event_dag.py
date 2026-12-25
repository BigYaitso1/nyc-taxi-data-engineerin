
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.exceptions import AirflowException
from airflow.utils.state import State
from airflow.utils.trigger_rule import TriggerRule
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


# ============================================================
# SETTINGS
# ============================================================

POSTGRES_CONN_ID = "postgres_default"

INGESTION_DAG_ID = "daily_postgres_to_clickhouse_nyc"
QUALITY_DAG_ID = "fact_taxi_data_quality_dag"

QUEUE_TABLE = "public.data_change_events"


# ============================================================
# 1. CLAIM EVENTS FROM POSTGRESQL QUEUE
# ============================================================

def claim_pending_events(**context):

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()

    try:
        with conn.cursor() as cursor:

            # Recover events left in processing after an interrupted run.
            # If a newer pending event for the same date exists,
            # the pending event will cover both changes.
            cursor.execute(f"""
                UPDATE {QUEUE_TABLE} AS processing
                SET
                    status = 'processed',
                    processed_at = NOW(),
                    error_message = 'Superseded by a newer pending event'
                WHERE processing.status = 'processing'
                  AND EXISTS (
                      SELECT 1
                      FROM {QUEUE_TABLE} AS pending
                      WHERE pending.status = 'pending'
                        AND pending.table_name = processing.table_name
                        AND pending.load_date = processing.load_date
                  );
            """)

            # Return remaining interrupted events to pending.
            cursor.execute(f"""
                UPDATE {QUEUE_TABLE}
                SET
                    status = 'pending',
                    error_message = COALESCE(
                        error_message,
                        'Recovered after interrupted Airflow run'
                    )
                WHERE status = 'processing';
            """)

            # Atomically claim all pending events.
            cursor.execute(f"""
                WITH picked AS (
                    SELECT event_id
                    FROM {QUEUE_TABLE}
                    WHERE status = 'pending'
                    ORDER BY created_at, event_id
                    FOR UPDATE SKIP LOCKED
                ),
                claimed AS (
                    UPDATE {QUEUE_TABLE} AS events
                    SET
                        status = 'processing',
                        error_message = NULL
                    FROM picked
                    WHERE events.event_id = picked.event_id
                    RETURNING
                        events.event_id,
                        events.table_name,
                        events.load_date
                )
                SELECT
                    event_id,
                    table_name,
                    load_date
                FROM claimed
                ORDER BY event_id;
            """)

            rows = cursor.fetchall()

        conn.commit()

        event_ids = []
        requested_dates_set = set()

        for event_id, table_name, load_date in rows:
            event_ids.append(event_id)

            requested_dates_set.add(
                (table_name, load_date.isoformat())
            )

        requested_dates = [
            {
                "table_name": table_name,
                "load_date": load_date
            }
            for table_name, load_date in sorted(requested_dates_set)
        ]

        print(f"Claimed events: {len(event_ids)}")
        print(f"Requested dates: {requested_dates}")

        return {
            "event_ids": event_ids,
            "requested_dates": requested_dates
        }

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


# ============================================================
# 2. CHECK WHETHER THERE ARE EVENTS
# ============================================================

def has_events(**context):

    payload = context["ti"].xcom_pull(
        task_ids="claim_pending_events"
    )

    return bool(payload and payload.get("event_ids"))


# ============================================================
# 3. FINALIZE EVENTS AFTER INGESTION AND QUALITY CHECK
# ============================================================

def finalize_events(**context):

    ti = context["ti"]

    payload = ti.xcom_pull(
        task_ids="claim_pending_events"
    )

    if not payload or not payload.get("event_ids"):
        return

    event_ids = payload["event_ids"]

    dag_run = context["dag_run"]

    ingestion_ti = dag_run.get_task_instance(
        task_id="trigger_ingestion"
    )

    quality_ti = dag_run.get_task_instance(
        task_id="trigger_quality_check"
    )

    ingestion_state = ingestion_ti.state
    quality_state = quality_ti.state

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()

    try:
        with conn.cursor() as cursor:

            if (
                ingestion_state == State.SUCCESS
                and quality_state == State.SUCCESS
            ):

                cursor.execute(f"""
                    UPDATE {QUEUE_TABLE}
                    SET
                        status = 'processed',
                        processed_at = NOW(),
                        error_message = NULL
                    WHERE event_id = ANY(%s)
                      AND status = 'processing';
                """, (event_ids,))

                print(
                    f"Successfully processed events: {event_ids}"
                )

            else:

                error_message = (
                    f"Pipeline failed: "
                    f"ingestion={ingestion_state}, "
                    f"quality={quality_state}"
                )

                cursor.execute(f"""
                    UPDATE {QUEUE_TABLE}
                    SET
                        status = 'pending',
                        error_message = %s
                    WHERE event_id = ANY(%s)
                      AND status = 'processing';
                """, (error_message, event_ids))

                print(
                    f"Events returned to pending: {event_ids}"
                )

                conn.commit()

                raise AirflowException(error_message)

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


# ============================================================
# 4. DAG
# ============================================================

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="postgres_change_event_dag",
    default_args=default_args,
    description="Processes PostgreSQL change events and runs data quality checks",
    schedule_interval="* * * * *",
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    render_template_as_native_obj=True,
    tags=["postgres", "events", "data_quality"],
) as dag:

    claim_events = PythonOperator(
        task_id="claim_pending_events",
        python_callable=claim_pending_events,
    )

    check_events = ShortCircuitOperator(
        task_id="check_for_events",
        python_callable=has_events,
    )

    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id=INGESTION_DAG_ID,
        conf={
            "requested_dates": (
                "{{ ti.xcom_pull("
                "task_ids='claim_pending_events'"
                ")['requested_dates'] }}"
            )
        },
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=[State.SUCCESS],
        failed_states=[State.FAILED],
    )

    trigger_quality_check = TriggerDagRunOperator(
        task_id="trigger_quality_check",
        trigger_dag_id=QUALITY_DAG_ID,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=[State.SUCCESS],
        failed_states=[State.FAILED],
    )

    finish_events = PythonOperator(
        task_id="finalize_events",
        python_callable=finalize_events,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    claim_events >> check_events
    check_events >> trigger_ingestion
    trigger_ingestion >> trigger_quality_check
    trigger_quality_check >> finish_events
