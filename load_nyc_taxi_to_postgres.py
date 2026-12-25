
import os
import logging
from pathlib import Path
from getpass import getpass

import pandas as pd
import pyarrow.parquet as pq

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ============================================================
# 1. НАСТРОЙКИ ПРОЕКТА
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "dataset"

DB_USER = "postgres"
DB_HOST = "127.0.0.1"
DB_PORT = 5432
DB_NAME = "nyc_taxi_data"

BATCH_SIZE = 50_000
SQL_CHUNK_SIZE = 2_000

FILES = {
    "yellow": sorted(DATA_DIR.glob("yellow_tripdata_*.parquet")),
    "green": sorted(DATA_DIR.glob("green_tripdata_*.parquet")),
}


# ============================================================
# 2. ЛОГИРОВАНИЕ
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)


# ============================================================
# 3. СХЕМА POSTGRESQL
# ============================================================

TABLE_DDL = {
    "yellow_taxi_trips": """
        CREATE TABLE yellow_taxi_trips (
            vendorid INTEGER,
            pickup_datetime TIMESTAMPTZ,
            dropoff_datetime TIMESTAMPTZ,
            passenger_count NUMERIC(6, 2),
            trip_distance NUMERIC(12, 3),
            ratecodeid NUMERIC(6, 2),
            store_and_fwd_flag VARCHAR(1),
            pulocationid INTEGER,
            dolocationid INTEGER,
            payment_type INTEGER,
            fare_amount NUMERIC(18, 2),
            extra NUMERIC(18, 2),
            mta_tax NUMERIC(18, 2),
            tip_amount NUMERIC(18, 2),
            tolls_amount NUMERIC(18, 2),
            improvement_surcharge NUMERIC(18, 2),
            total_amount NUMERIC(18, 2),
            congestion_surcharge NUMERIC(18, 2),
            airport_fee NUMERIC(18, 2),
            source_file TEXT
        );
    """,

    "green_taxi_trips": """
        CREATE TABLE green_taxi_trips (
            vendorid INTEGER,
            pickup_datetime TIMESTAMPTZ,
            dropoff_datetime TIMESTAMPTZ,
            store_and_fwd_flag VARCHAR(1),
            ratecodeid NUMERIC(6, 2),
            pulocationid INTEGER,
            dolocationid INTEGER,
            passenger_count NUMERIC(6, 2),
            trip_distance NUMERIC(12, 3),
            fare_amount NUMERIC(18, 2),
            extra NUMERIC(18, 2),
            mta_tax NUMERIC(18, 2),
            tip_amount NUMERIC(18, 2),
            tolls_amount NUMERIC(18, 2),
            ehail_fee NUMERIC(18, 2),
            improvement_surcharge NUMERIC(18, 2),
            total_amount NUMERIC(18, 2),
            payment_type INTEGER,
            trip_type INTEGER,
            congestion_surcharge NUMERIC(18, 2),
            source_file TEXT
        );
    """
}


# ============================================================
# 4. ПОДГОТОВКА ДАННЫХ
# ============================================================

def prepare_dataframe(df, taxi_type, file_name):
    """Приводит Parquet-данные к структуре PostgreSQL."""

    df.columns = df.columns.str.lower()

    rename_map = {
        "tpep_pickup_datetime": "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "lpep_pickup_datetime": "pickup_datetime",
        "lpep_dropoff_datetime": "dropoff_datetime",
    }

    df = df.rename(columns=rename_map)

    # Добавляем отсутствующие поля.
    if taxi_type == "yellow":
        columns = [
            "vendorid", "pickup_datetime", "dropoff_datetime",
            "passenger_count", "trip_distance", "ratecodeid",
            "store_and_fwd_flag", "pulocationid", "dolocationid",
            "payment_type", "fare_amount", "extra", "mta_tax",
            "tip_amount", "tolls_amount", "improvement_surcharge",
            "total_amount", "congestion_surcharge", "airport_fee"
        ]
    else:
        columns = [
            "vendorid", "pickup_datetime", "dropoff_datetime",
            "store_and_fwd_flag", "ratecodeid", "pulocationid",
            "dolocationid", "passenger_count", "trip_distance",
            "fare_amount", "extra", "mta_tax", "tip_amount",
            "tolls_amount", "ehail_fee", "improvement_surcharge",
            "total_amount", "payment_type", "trip_type",
            "congestion_surcharge"
        ]

    for column in columns:
        if column not in df.columns:
            df[column] = None

    df = df[columns].copy()

    # Приводим даты к UTC.
    for column in ["pickup_datetime", "dropoff_datetime"]:
        df[column] = pd.to_datetime(
            df[column], errors="coerce", utc=True
        )

    # Целочисленные поля с поддержкой NULL.
    integer_columns = [
        "vendorid", "pulocationid", "dolocationid",
        "payment_type"
    ]

    if "trip_type" in df.columns:
        integer_columns.append("trip_type")

    for column in integer_columns:
        df[column] = pd.to_numeric(
            df[column], errors="coerce"
        ).astype("Int64")

    df["source_file"] = file_name

    return df


# ============================================================
# 5. СОЗДАНИЕ ТАБЛИЦ
# ============================================================

def recreate_tables(engine):
    """Пересоздаёт только две таблицы NYC Taxi."""

    with engine.begin() as connection:

        connection.execute(text(
            "DROP TABLE IF EXISTS yellow_taxi_trips;"
        ))

        connection.execute(text(
            "DROP TABLE IF EXISTS green_taxi_trips;"
        ))

        for table_name, ddl in TABLE_DDL.items():
            connection.execute(text(ddl))

            logger.info(
                "Создана таблица %s", table_name
            )


# ============================================================
# 6. ЗАГРУЗКА ОДНОГО PARQUET-ФАЙЛА
# ============================================================

def load_file(engine, file_path, taxi_type):

    table_name = f"{taxi_type}_taxi_trips"

    logger.info("Начинаем загрузку: %s", file_path.name)

    parquet_file = pq.ParquetFile(file_path)

    total_rows = 0

    # Одна транзакция на один файл.
    with engine.begin() as connection:

        for batch in parquet_file.iter_batches(
            batch_size=BATCH_SIZE
        ):

            df = batch.to_pandas()

            df = prepare_dataframe(
                df,
                taxi_type,
                file_path.name
            )

            df.to_sql(
                name=table_name,
                con=connection,
                if_exists="append",
                index=False,
                chunksize=SQL_CHUNK_SIZE,
                method="multi"
            )

            total_rows += len(df)

            logger.info(
                "%s: загружено %s строк",
                file_path.name,
                f"{total_rows:,}"
            )

    logger.info(
        "Файл %s успешно загружен. Всего строк: %s",
        file_path.name,
        f"{total_rows:,}"
    )

    return total_rows


# ============================================================
# 7. ПРОВЕРКА РЕЗУЛЬТАТА
# ============================================================

def check_results(engine):

    queries = {
        "yellow_taxi_trips": """
            SELECT
                COUNT(*) AS total_rows,
                MIN(pickup_datetime) AS first_trip,
                MAX(pickup_datetime) AS last_trip
            FROM yellow_taxi_trips;
        """,

        "green_taxi_trips": """
            SELECT
                COUNT(*) AS total_rows,
                MIN(pickup_datetime) AS first_trip,
                MAX(pickup_datetime) AS last_trip
            FROM green_taxi_trips;
        """
    }

    with engine.connect() as connection:

        for table_name, query in queries.items():

            result = connection.execute(
                text(query)
            ).mappings().one()

            logger.info(
                "%s | Строк: %s | Начало: %s | Конец: %s",
                table_name,
                f"{result['total_rows']:,}",
                result["first_trip"],
                result["last_trip"]
            )


# ============================================================
# 8. ОСНОВНАЯ ФУНКЦИЯ
# ============================================================

def main():

    logger.info("Запуск NYC Taxi ETL")

    # Проверяем исходные файлы.
    all_files = FILES["yellow"] + FILES["green"]

    if len(FILES["yellow"]) != 4 or len(FILES["green"]) != 4:
        raise RuntimeError(
            "Ожидалось 4 Yellow и 4 Green Parquet-файла. "
            f"Найдено: Yellow={len(FILES['yellow'])}, "
            f"Green={len(FILES['green'])}"
        )

    logger.info("Найдено файлов: %s", len(all_files))

    # Получаем пароль, не сохраняя его в коде.
    password = os.getenv("NYC_TAXI_DB_PASSWORD")

    if not password:
        password = getpass(
            "Введите пароль PostgreSQL для пользователя postgres: "
        )

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=DB_USER,
        password=password,
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME
    )

    engine = create_engine(
        database_url,
        pool_pre_ping=True
    )

    try:
        # Проверяем подключение.
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        logger.info("Подключение к PostgreSQL успешно")

        # ВАЖНО: пересоздаются только две таблицы проекта.
        recreate_tables(engine)

        total_loaded = 0

        for taxi_type in ["yellow", "green"]:

            for file_path in FILES[taxi_type]:

                loaded = load_file(
                    engine,
                    file_path,
                    taxi_type
                )

                total_loaded += loaded

        logger.info(
            "Общая загрузка завершена. Строк: %s",
            f"{total_loaded:,}"
        )

        check_results(engine)

        logger.info("NYC Taxi ETL успешно завершён")

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
