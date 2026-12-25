import os
import pandas as pd
from sqlalchemy import create_engine, inspect
from sqlalchemy.types import TIMESTAMP, Integer, Float, String
from datetime import datetime

# --- Подключение к Postgres ---
DB_USER = "postgres"
DB_PASS = "seva3056"
DB_HOST = "localhost"
DB_PORT = "5432"
DB_NAME = "mydb"

DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DATABASE_URL)

DATA_DIR = r"C:\Users\snips\OneDrive\Desktop\docker_data\dataset"
TABLE_NAME = "nyc_taxi_all"

# --- Полная схема ---
COLUMN_TYPES = {
    "vendorid": Integer,
    "pickup_datetime": TIMESTAMP,
    "dropoff_datetime": TIMESTAMP,
    "passenger_count": Integer,
    "trip_distance": Float,
    "pulocationid": Integer,
    "dolocationid": Integer,
    "ratecodeid": Integer,
    "store_and_fwd_flag": String(1),
    "payment_type": Integer,
    "fare_amount": Float,
    "extra": Float,
    "mta_tax": Float,
    "tip_amount": Float,
    "tolls_amount": Float,
    "improvement_surcharge": Float,
    "total_amount": Float,
    "congestion_surcharge": Float,
    "airport_fee": Float,
    "trip_type": Integer,
    "cbd_congestion_fee": Float,
    "taxi_type": String(10),
}

COLUMN_ORDER = list(COLUMN_TYPES.keys())
OPTIONAL_COLUMNS = ["airport_fee", "trip_type", "cbd_congestion_fee"]
REQUIRED_COLUMNS = [
    "vendorid", "pickup_datetime", "dropoff_datetime", "passenger_count",
    "trip_distance", "pulocationid", "dolocationid", "ratecodeid",
    "store_and_fwd_flag", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge"
]

def log(message, level="INFO"):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {message}")

def load_files():
    files = [f for f in os.listdir(DATA_DIR) if f.endswith(".parquet")]
    log(f"Найдено файлов для загрузки: {len(files)}")

    for i, file in enumerate(files, 1):
        file_path = os.path.join(DATA_DIR, file)
        log(f"Обработка файла {i}/{len(files)}: {file}")

        if file.startswith("yellow"):
            taxi_type = "yellow"
        elif file.startswith("green"):
            taxi_type = "green"
        else:
            log(f"Пропускаем: {file} (неизвестный префикс)", "WARNING")
            continue

        try:
            # Читаем файл
            df = pd.read_parquet(file_path, engine="pyarrow")
            log(f"Считано строк: {len(df):,}")

            # Приводим названия колонок к нижнему регистру
            df.columns = df.columns.str.lower()

            # Переименовываем колонки дат
            rename_map = {}
            if "tpep_pickup_datetime" in df.columns:
                rename_map["tpep_pickup_datetime"] = "pickup_datetime"
            if "tpep_dropoff_datetime" in df.columns:
                rename_map["tpep_dropoff_datetime"] = "dropoff_datetime"
            if "lpep_pickup_datetime" in df.columns:
                rename_map["lpep_pickup_datetime"] = "pickup_datetime"
            if "lpep_dropoff_datetime" in df.columns:
                rename_map["lpep_dropoff_datetime"] = "dropoff_datetime"
            if rename_map:
                df.rename(columns=rename_map, inplace=True)

            # Добавляем недостающие колонки
            for col in REQUIRED_COLUMNS:
                if col not in df.columns:
                    df[col] = None

            for col in OPTIONAL_COLUMNS:
                if col not in df.columns:
                    df[col] = None

            # Добавляем колонку taxi_type
            df["taxi_type"] = taxi_type
            df = df[COLUMN_ORDER]

            # Проверяем существование таблицы
            inspector = inspect(engine)
            table_exists = inspector.has_table(TABLE_NAME)

            # Загружаем данные
            if not table_exists:
                log(f"Создаём таблицу {TABLE_NAME}...")
                df.to_sql(TABLE_NAME, engine, if_exists="replace", index=False, dtype=COLUMN_TYPES, method='multi', chunksize=10000)
                log(f"Таблица создана, загружено строк: {len(df):,}")
            else:
                df.to_sql(TABLE_NAME, engine, if_exists="append", index=False, method='multi', chunksize=10000)
                log(f"Добавлено строк: {len(df):,}")

        except Exception as e:
            log(f"Ошибка при загрузке {file}: {str(e)}", "ERROR")
            continue

    log("✅ Все файлы успешно обработаны!")

if __name__ == "__main__":
    load_files()