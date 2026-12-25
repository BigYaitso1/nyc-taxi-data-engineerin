# SQL_QUERIES.md

# NYC Taxi — SQL-запросы проекта

Документ содержит основные SQL-запросы для исследования исходных данных PostgreSQL, проверки качества данных и контроля аналитической таблицы ClickHouse.

## 1. Проверка количества записей

### Yellow Taxi

```sql
SELECT COUNT(*) AS total_rows
FROM yellow_taxi_trips;
```

Результат: 12 672 737 записей.

### Green Taxi

```sql
SELECT COUNT(*) AS total_rows
FROM green_taxi_trips;
```

Результат: 270 456 записей.

## 2. Проверка количества записей по исходным файлам

```sql
SELECT
    source_file,
    COUNT(*) AS rows_count
FROM yellow_taxi_trips
GROUP BY source_file
ORDER BY source_file;
```

Для Green Taxi:

```sql
SELECT
    source_file,
    COUNT(*) AS rows_count
FROM green_taxi_trips
GROUP BY source_file
ORDER BY source_file;
```

## 3. Проверка поставщиков такси

```sql
SELECT
    vendorid,
    COUNT(*) AS trips_count
FROM yellow_taxi_trips
GROUP BY vendorid
ORDER BY vendorid;
```

Ранее полученные результаты Yellow Taxi:

| vendorid | trips_count |
|---|---:|
| 1 | 3 441 822 |
| 2 | 9 227 348 |
| 6 | 3 567 |

Для Green Taxi:

```sql
SELECT
    vendorid,
    COUNT(*) AS trips_count
FROM green_taxi_trips
GROUP BY vendorid
ORDER BY vendorid;
```

Ранее полученные результаты:

| vendorid | trips_count |
|---|---:|
| 1 | 36 175 |
| 2 | 234 281 |

Примечание: vendorid обозначает поставщика технологий такси, а не индивидуального водителя.

## 4. Проверка качества данных

### Отрицательные суммы

```sql
SELECT
    COUNT(*) FILTER (WHERE fare_amount < 0) AS negative_fares,
    COUNT(*) FILTER (WHERE total_amount < 0) AS negative_totals
FROM yellow_taxi_trips;
```

### Некорректная продолжительность поездки

```sql
SELECT COUNT(*) AS invalid_time_rows
FROM yellow_taxi_trips
WHERE dropoff_datetime < pickup_datetime;
```

### Пропущенные значения

```sql
SELECT
    COUNT(*) FILTER (WHERE passenger_count IS NULL) AS missing_passengers,
    COUNT(*) FILTER (WHERE trip_distance IS NULL) AS missing_distance,
    COUNT(*) FILTER (WHERE fare_amount IS NULL) AS missing_fare,
    COUNT(*) FILTER (WHERE total_amount IS NULL) AS missing_total
FROM yellow_taxi_trips;
```

Аналогичные проверки выполнялись для green_taxi_trips.

## 5. Проверка таблицы ClickHouse

```sql
DESCRIBE TABLE nyc_taxi_analytics.fact_taxi_trips;
```

Проверка количества записей:

```sql
SELECT COUNT(*)
FROM nyc_taxi_analytics.fact_taxi_trips;
```

Проверка структуры и параметров таблицы:

```sql
SELECT
    database,
    name,
    engine,
    partition_key,
    sorting_key
FROM system.tables
WHERE database = 'nyc_taxi_analytics'
  AND name = 'fact_taxi_trips';
```

## 6. Проверка подключений из Airflow

PostgreSQL:

```sql
SELECT current_database(), COUNT(*)
FROM yellow_taxi_trips;
```

ClickHouse:

```sql
SELECT currentDatabase(), 1;
```

Оба запроса успешно выполнялись из контейнера Airflow Scheduler.

---

## Примечание

Запросы предназначены для PostgreSQL и ClickHouse в зависимости от указанного раздела.

Результаты проверок относятся к состоянию данных на 09.12.2026. При повторном выполнении результаты могут измениться.
## 14. Успешный перенос данных из PostgreSQL в ClickHouse — 14.12.2026

### Выполненная задача

Создан и успешно запущен Airflow DAG `postgres_to_clickhouse_nyc`, выполняющий перенос данных из PostgreSQL в ClickHouse.

### Реализация

- Источник: PostgreSQL, база `nyc_taxi_data`.
- Приёмник: ClickHouse, база `nyc_taxi_analytics`.
- Целевая таблица: `fact_taxi_trips`.
- Использованы `PostgresHook`, `BaseHook`, `clickhouse_driver`.
- Чтение данных выполняется пакетами по 50 000 строк через серверный курсор PostgreSQL.
- Для загрузки используется временная таблица.
- Перед публикацией проверяется количество перенесённых записей.
- После успешной проверки выполняется `EXCHANGE TABLES`.

### Результаты переноса

| Источник | Количество записей |
|---|---:|
| Yellow | 12 672 737 |
| Green | 270 456 |
| Всего | 12 943 193 |

Проверка количества записей в PostgreSQL и ClickHouse показала полное совпадение.

### Проверка качества дат

Обнаружены записи за пределами ожидаемого периода январь–апрель 2023 года:

- Yellow: 62 записи до начала периода и 46 после его окончания.
- Green: 4 записи до начала периода.
- Всего: 112 записей.

Записи не удалялись и не изменялись. Они сохранены в аналитической таблице для последующего анализа качества данных.

### Итог

Первый запуск DAG завершился со статусом SUCCESS. Все 12 943 193 записи успешно перенесены и проверены в ClickHouse.

## Анализ доходов и выявление инсайтов

Источник данных: `nyc_taxi_analytics.fact_taxi_trips`.

Период исходных файлов: январь — апрель 2023 года.

### Запрос 1. Анализ сумм поездок по месяцам

Группировка по `service_type` и `source_file`.

Рассчитываемые метрики:
- `trips_count` — количество поездок;
- `total_revenue` — сумма `total_amount`;
- `fare_revenue` — сумма `fare_amount`;
- `total_tips` — сумма чаевых;
- `avg_check` — средняя сумма поездки;
- `revenue_per_mile` — отношение общей суммы поездок к общему пробегу.

Результаты:

| Тип | Месяц | Поездки | Total amount | Средний чек |
|---|---|---:|---:|---:|
| Green | Январь | 68 211 | 1 486 275,22 | 21,79 |
| Green | Февраль | 64 809 | 1 418 317,50 | 21,88 |
| Green | Март | 72 044 | 1 606 027,18 | 22,29 |
| Green | Апрель | 65 392 | 1 509 323,88 | 23,08 |
| Yellow | Январь | 3 066 766 | 82 865 192,22 | 27,02 |
| Yellow | Февраль | 2 913 955 | 78 380 973,40 | 26,90 |
| Yellow | Март | 3 403 766 | 94 636 357,06 | 27,80 |
| Yellow | Апрель | 3 288 250 | 92 957 238,38 | 28,27 |

### Запрос 2. Анализ наиболее доходных зон посадки

Группировка по `service_type` и `pulocationid`.

Первые пять результатов:

| Зона | Поездки | Total amount | Средний чек |
|---:|---:|---:|---:|
| 132 | 635 327 | 49 175 900,90 | 77,40 |
| 138 | 401 190 | 25 653 995,59 | 63,94 |
| 161 | 580 798 | 13 937 028,65 | 24,00 |
| 237 | 590 734 | 11 761 261,65 | 19,91 |
| 230 | 423 160 | 11 309 418,60 | 26,73 |

Все первые 20 результатов общего рейтинга относятся к Yellow.

### Запрос 3. Сравнение Vendor ID

| Тип | Vendor ID | Поездки | Total amount | Средний чек |
|---|---:|---:|---:|---:|
| Yellow | 2 | 9 227 348 | 257 908 494,38 | 27,95 |
| Yellow | 1 | 3 441 822 | 90 771 080,91 | 26,37 |
| Yellow | 6 | 3 567 | 160 185,77 | 44,91 |
| Green | 2 | 234 281 | 5 228 670,24 | 22,32 |
| Green | 1 | 36 175 | 791 273,54 | 21,87 |

Примечание: `vendorid` обозначает поставщика технологии таксометра, а не конкретного водителя.

Ограничение: в исходном наборе данных отсутствует идентификатор водителя. Поэтому индивидуальные доходы водителей определить невозможно.

## Customer churn: пересечение Yellow и Green

**Цель:** найти совпадающие сочетания типа оплаты и маршрута между Yellow Taxi и Green Taxi.

### Запрос 1. Проверка доступности признаков

```sql
SELECT
    service_type,
    count() AS trips_count,
    countIf(payment_type IS NOT NULL) AS trips_with_payment_type,
    countIf(
        pickup_datetime IS NOT NULL
        AND dropoff_datetime IS NOT NULL
    ) AS trips_with_timestamps,
    countIf(
        pulocationid IS NOT NULL
        AND dolocationid IS NOT NULL
    ) AS trips_with_zones,
    countIf(
        trip_distance IS NOT NULL
        AND trip_distance > 0
    ) AS trips_with_distance
FROM nyc_taxi_analytics.fact_taxi_trips
GROUP BY service_type
ORDER BY service_type;
```

Результат:

| Сервис | Всего | С типом оплаты | С временными метками | С обеими зонами | С положительным пробегом |
|---|---:|---:|---:|---:|---:|
| Green | 270 456 | 252 292 | 270 456 | 270 456 | 257 782 |
| Yellow | 12 672 737 | 12 672 737 | 12 672 737 | 12 672 737 | 12 497 015 |

### Запрос 2. Совпадающие маршрутно-платёжные профили

```sql
SELECT
    payment_type,
    pulocationid,
    dolocationid,
    countIf(service_type = 'yellow') AS yellow_trips,
    countIf(service_type = 'green') AS green_trips,
    round(
        100.0 * countIf(service_type = 'green')
        / nullIf(count(), 0),
        2
    ) AS green_share_pct
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE payment_type IS NOT NULL
  AND pulocationid IS NOT NULL
  AND dolocationid IS NOT NULL
GROUP BY
    payment_type,
    pulocationid,
    dolocationid
HAVING yellow_trips > 0
   AND green_trips > 0
ORDER BY green_trips DESC
LIMIT 20;
```

### Примеры результата

| payment_type | pulocationid | dolocationid | yellow_trips | green_trips | green_share_pct |
|---:|---:|---:|---:|---:|---:|
| 1 | 74 | 75 | 1 795 | 5 489 | 75,36 |
| 1 | 74 | 236 | 779 | 3 958 | 83,55 |
| 1 | 75 | 74 | 3 487 | 3 820 | 52,28 |
| 2 | 95 | 95 | 118 | 2 347 | 95,21 |
| 1 | 75 | 236 | 4 688 | 1 986 | 29,76 |

### Интерпретация

`green_share_pct` рассчитывается как отношение количества поездок Green к общему количеству поездок Yellow и Green для конкретного сочетания типа оплаты и маршрута.

Показатель отражает долю Green в найденном сочетании, а не процент пассажиров, перешедших из Yellow в Green.

Ограничение: в `fact_taxi_trips` отсутствуют `card_last4` и постоянный идентификатор пассажира. Поэтому индивидуальные пассажирские сессии и фактическую миграцию установить нельзя.

SELECT
    service_type,
    toStartOfHour(pickup_datetime) AS pickup_hour,
    count() AS pickup_count,
    countIf(
        fare_amount > 0
        AND trip_distance > 0
    ) AS valid_price_trips,
    round(
        avgIf(
            fare_amount,
            fare_amount > 0 AND trip_distance > 0
        ),
        2
    ) AS avg_fare,
    round(
        avgIf(
            trip_distance,
            fare_amount > 0 AND trip_distance > 0
        ),
        2
    ) AS avg_trip_distance
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE pickup_datetime >= '2023-01-01 00:00:00'
  AND pickup_datetime < '2023-05-01 00:00:00'
GROUP BY
    service_type,
    pickup_hour
ORDER BY
    service_type,
    pickup_hour;


Пиковый час по среднему pickup_count            18:00    17:00
Среднее число поездок в пиковый час            7 514,01   176,52
Средний avg_fare в пиковый час                  17,64    16,46
Минимальный час по среднему pickup_count        04:00    05:00
Среднее число поездок в минимальный час          573,22    13,26
Средний avg_fare в минимальный час              26,29    23,35
Корреляция pickup_count и avg_fare           −0,595   −0,313

Корреляция рассчитана между почасовыми значениями pickup_count и
avg_fare отдельно для каждого сервиса за весь период. Отрицательная
корреляция указывает на обратную статистическую связь, но не доказывает
причинное влияние спроса на тариф.

Ограничение: в исходных данных нет истории динамических тарифов или
цены, предложенной пассажиру до заказа. Средняя фактическая стоимость
также зависит от длины поездки. Поэтому результат является анализом
связи спроса и фактической средней стоимости, а не строгим измерением
ценовой эластичности или доказательством гистерезиса.


## Расчёт скорости и эффективности поездок Yellow и Green Taxi

**Цель:** рассчитать среднюю продолжительность, среднее расстояние и среднюю скорость поездок для Yellow Taxi и Green Taxi за январь–апрель 2023 года.

**Источник данных:** `nyc_taxi_analytics.fact_taxi_trips`.

### SQL-запрос

```sql
SELECT
    service_type,
    source_file,
    count() AS total_trips,

    countIf(
        trip_distance > 0
        AND dropoff_datetime > pickup_datetime
    ) AS valid_trips,

    round(
        avgIf(
            dateDiff('second', pickup_datetime, dropoff_datetime) / 60,
            trip_distance > 0 AND dropoff_datetime > pickup_datetime
        ),
        2
    ) AS avg_duration_min,

    round(
        avgIf(
            toFloat64(trip_distance),
            trip_distance > 0 AND dropoff_datetime > pickup_datetime
        ),
        2
    ) AS avg_distance_miles,

    round(
        avgIf(
            toFloat64(trip_distance) * 3600
            / nullIf(
                dateDiff('second', pickup_datetime, dropoff_datetime),
                0
            ),
            trip_distance > 0 AND dropoff_datetime > pickup_datetime
        ),
        2
    ) AS avg_speed_mph

FROM nyc_taxi_analytics.fact_taxi_trips

WHERE pickup_datetime >= '2023-01-01 00:00:00'
  AND pickup_datetime < '2023-05-01 00:00:00'

GROUP BY service_type, source_file

ORDER BY service_type, source_file;
```

### Описание показателей

- `total_trips` — общее количество поездок.
- `valid_trips` — количество поездок с положительным расстоянием и временем окончания позже времени начала.
- `avg_duration_min` — средняя продолжительность поездки в минутах.
- `avg_distance_miles` — среднее расстояние поездки в милях.
- `avg_speed_mph` — средняя скорость поездки в милях в час.

Скорость отдельной поездки рассчитывается по формуле:

V = \frac{S \times 3600}{T}

где:

(S) — расстояние поездки в милях;

(T) — продолжительность поездки в секундах.

Итоговый показатель `avg_speed_mph` — среднее арифметическое скоростей отдельных подходящих поездок.

### Результаты выполнения

| Сервис | Месяц | Всего поездок | Подходящих поездок | Средняя длительность, мин | Среднее расстояние, мили | Скорость, миль/ч |
|---|---|---:|---:|---:|---:|---:|
| Green | Январь | 68 208 | 64 854 | 18,09 | 8,53 | 43,69 |
| Green | Февраль | 64 808 | 61 944 | 17,73 | 14,33 | 62,25 |
| Green | Март | 72 044 | 68 655 | 18,26 | 13,06 | 62,92 |
| Green | Апрель | 65 392 | 62 298 | 18,43 | 13,45 | 62,71 |
| Yellow | Январь | 3 066 728 | 3 020 799 | 15,74 | 3,91 | 15,97 |
| Yellow | Февраль | 2 913 950 | 2 872 496 | 16,09 | 3,92 | 14,70 |
| Yellow | Март | 3 403 755 | 3 354 778 | 16,96 | 3,96 | 15,43 |
| Yellow | Апрель | 3 288 196 | 3 247 786 | 17,32 | 4,15 | 14,74 |

### Выводы

1. Для Yellow Taxi среднее расстояние поездок оставалось относительно стабильным, а продолжительность постепенно увеличивалась.
2. Средняя скорость Yellow Taxi находилась в диапазоне 14,70–15,97 миль/ч.
3. Для Green Taxi среднее расстояние было выше, чем для Yellow Taxi.
4. Расчётная средняя скорость Green Taxi в феврале–апреле составляла около 62–63 миль/ч. Эти значения выглядят необычно высокими для городских поездок и требуют осторожной интерпретации.
5. Расчёт выполнялся только для поездок с положительным расстоянием и корректной продолжительностью. Исходные данные не изменялись.

Ограничение:средняя скорость рассчитана как среднее арифметическое индивидуальных скоростей поездок, а не как отношение суммарного расстояния к суммарному времени.

## Оптимизация ClickHouse: Skip Index и Bloom Filter

**Цель:** проверить, позволяет ли дополнительный индекс Bloom Filter сократить количество читаемых гранул при фильтрации поездок по типу оплаты.

**Таблица:** `nyc_taxi_analytics.fact_taxi_trips`.

**Столбец для индексации:** `payment_type`.

### 1. Исходный запрос и план выполнения

Для проверки использовался запрос, подсчитывающий поездки Yellow Taxi с оплатой картой (`payment_type = 1`) за январь–апрель 2023 года.

```sql
EXPLAIN indexes = 1
SELECT
    count() AS trips_count
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE service_type = 'yellow'
  AND payment_type = 1
  AND pickup_datetime >= '2023-01-01 00:00:00'
  AND pickup_datetime < '2023-05-01 00:00:00';
```

**Результат до оптимизации:**

- MinMax: 21 Part из 35, 1650 гранул из 1664.
- Partition: 21 Part из 21, 1650 гранул.
- PrimaryKey: использует `pickup_datetime` и `service_type`, 1650 гранул.
- Отдельного индекса по `payment_type` не было.

### 2. Создание Bloom Filter

Добавлен пропускающий индекс по столбцу `payment_type`.

```sql
ALTER TABLE nyc_taxi_analytics.fact_taxi_trips
ADD INDEX idx_payment_type_bloom payment_type
TYPE bloom_filter(0.01)
GRANULARITY 4;
```

Для построения индекса по уже существующим данным выполнена материализация:

```sql
ALTER TABLE nyc_taxi_analytics.fact_taxi_trips
MATERIALIZE INDEX idx_payment_type_bloom;
```

**Параметры индекса:**

- `idx_payment_type_bloom` — имя индекса.
- `payment_type` — индексируемый столбец.
- `bloom_filter(0.01)` — вероятность ложноположительного результата 1%.
- `GRANULARITY 4` — индексный блок охватывает четыре гранулы таблицы.

### 3. Повторный план выполнения

После материализации повторно выполнен исходный запрос:

```sql
EXPLAIN indexes = 1
SELECT
    count() AS trips_count
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE service_type = 'yellow'
  AND payment_type = 1
  AND pickup_datetime >= '2023-01-01 00:00:00'
  AND pickup_datetime < '2023-05-01 00:00:00';
```

В плане выполнения появился дополнительный раздел:

```text
Skip
    Name: idx_payment_type_bloom
    Description: bloom_filter GRANULARITY 4
    Parts: 21/21
    Granules: 1642/1650
```

### 4. Сравнение результатов

| Показатель | До оптимизации | После оптимизации |
|---|---:|---:|
| Количество Parts для Skip Index | — | 21 |
| Проверяемые гранулы | 1650 | 1642 |
| Исключённые гранулы | 0 | 8 |


### 5. Вывод

Bloom Filter успешно создан, материализован и используется ClickHouse при фильтрации по `payment_type`.

После добавления индекса удалось исключить 8 гранул из 1650, что составляет около 0,48%.

Эффект оптимизации оказался небольшим. Это связано с распределением значений `payment_type` по гранулам: большинство групп данных всё ещё необходимо проверять.

**Итог:** эксперимент подтвердил работоспособность Skip Index и Bloom Filter. Фактическое ускорение запроса в секундах отдельно не измерялось, поэтому делать вывод о проценте
 ускорения выполнения нельзя.

## Оптимизация ClickHouse: Partitioning (партицирование)

### 1. Цель

Проверить существующее партицирование таблицы `fact_taxi_trips` и изучить распределение данных по месячным партициям.

### 2. Настройка партицирования

В таблице `nyc_taxi_analytics.fact_taxi_trips` уже используется месячное партицирование по дате начала поездки:

```sql
PARTITION BY toYYYYMM(pickup_datetime)
```

Функция `toYYYYMM()` формирует идентификатор партиции в формате `ГГГГММ`. Например, `202301` соответствует январю 2023 года.

### 3. Запрос для проверки партиций

```sql
SELECT
    partition,
    count() AS parts_count,
    sum(rows) AS rows_count,
    formatReadableSize(sum(bytes_on_disk)) AS data_size
FROM system.parts
WHERE database = 'nyc_taxi_analytics'
  AND table = 'fact_taxi_trips'
  AND active
GROUP BY partition
ORDER BY partition;
```

Запрос обращается к системной таблице `system.parts` и показывает количество активных частей данных, число строк и занимаемый размер для каждой партиции.

### 4. Результаты выполнения

| Партиция | Активных частей | Строк | Размер |
|---|---:|---:|---:|
| 200101 | 1 | 6 | 1.76 KiB |
| 200212 | 2 | 3 | 2.91 KiB |
| 200301 | 1 | 4 | 1.68 KiB |
| 200812 | 2 | 12 | 3.41 KiB |
| 200901 | 2 | 2 | 2.80 KiB |
| 201411 | 1 | 1 | 1.40 KiB |
| 202210 | 2 | 11 | 3.41 KiB |
| 202212 | 2 | 27 | 4.03 KiB |
| 202301 | 5 | 3 134 957 | 100.77 MiB |
| 202302 | 7 | 2 978 795 | 93.79 MiB |
| 202303 | 6 | 3 475 699 | 110.24 MiB |
| 202304 | 3 | 3 353 630 | 106.26 MiB |
| 202305 | 1 | 46 | 3.33 KiB |

**Общее количество строк: 12 943 193.**

### 5. Вывод

Проверка подтвердила, что таблица `fact_taxi_trips` уже использует месячное партицирование по `pickup_datetime`.

Основной объём данных находится в партициях за январь–апрель 2023 года. Также присутствуют небольшие партиции с историческими датами поездок.

Изменять структуру таблицы или создавать партиции заново не потребовалось: необходимое партицирование уже было настроено при создании таблицы.

## Оптимизация ClickHouse: Query Result Cache

### 1. Цель

Изучить механизм Query Result Cache в ClickHouse.

Query Result Cache позволяет сохранять результаты выполнения SELECT-запросов и повторно использовать их при последующих обращениях, если сохранённый результат доступен и актуален.

### 2. Аналитический запрос

Для проверки использовалась таблица `nyc_taxi_analytics.fact_taxi_trips`.

```sql
SELECT
    service_type,
    payment_type,
    count() AS trips_count,
    round(sum(total_amount), 2) AS total_amount
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE pickup_datetime >= '2023-01-01 00:00:00'
  AND pickup_datetime < '2023-05-01 00:00:00'
  AND payment_type IS NOT NULL
GROUP BY
    service_type,
    payment_type
ORDER BY
    service_type,
    payment_type
SETTINGS
    use_query_cache = 1,
    query_cache_ttl = 300,
    query_cache_tag = 'mentor_query_cache_test';
```

### 3. Проверка содержимого кэша

```sql
SELECT *
FROM system.query_cache;
```

В системной таблице появилась запись с тегом `mentor_query_cache_test`.

Результат:
- Размер сохранённого результата: 3330 байт.
- Время жизни записи: 300 секунд.
- Запись успешно создана.

### 4. Проверка использования кэша

Для анализа выполнения запросов использовался запрос:

```sql
SELECT
    event_time,
    query_duration_ms,
    query_cache_usage,
    ProfileEvents['QueryCacheHits'] AS cache_hits,
    ProfileEvents['QueryCacheMisses'] AS cache_misses,
    query
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query LIKE '%mentor_query_cache_test%'
ORDER BY event_time DESC
LIMIT 10;
```

Полученные результаты:

| Время выполнения | Длительность | Использование кэша | Cache hits | Cache misses |
|---|---:|---|---:|---:|
| 1-й запуск | 407 мс | Write | 0 | 1 |
| 2-й запуск | 21 мс | None | 0 | 0 |
| 3-й запуск | 310 мс | Write | 0 | 1 |
| 4-й запуск | 12 мс | None | 0 | 0 |
| 5-й запуск | 4 мс | None | 0 | 0 |

### 5. Вывод

В ходе тестирования подтверждена возможность записи результатов SELECT-запросов в Query Result Cache. Это подтверждается записями `Write` в `system.query_log` и наличием сохранённого результата в `system.query_cache`.

При повторном выполнении запросов использование кэша не было подтверждено: значение `query_cache_usage` оставалось `None`, а `cache_hits` — равным нулю.

Таким образом, механизм записи результата в кэш проверен, однако успешное повторное чтение результата из кэша в рамках данного теста не подтверждено.

## Оптимизация ClickHouse: Materialized View (SummingMergeTree + POPULATE)

### 1. Цель

Изучить механизм Materialized View в ClickHouse и создать предварительно агрегированное представление для анализа количества поездок и суммы платежей по месяцам, сервисам и типам оплаты.

Используется движок `SummingMergeTree`, который суммирует числовые показатели для записей с одинаковым ключом сортировки при слиянии частей данных.

### 2. Создание Materialized View

Для хранения агрегированных данных создано представление `mv_monthly_payment_summary`.

```sql
CREATE MATERIALIZED VIEW nyc_taxi_analytics.mv_monthly_payment_summary
ENGINE = SummingMergeTree
ORDER BY (month, service_type, payment_type)
POPULATE
AS
SELECT
    toDate(toStartOfMonth(pickup_datetime)) AS month,
    service_type,
    assumeNotNull(payment_type) AS payment_type,
    count() AS trips_count,
    sum(total_amount) AS total_amount
FROM nyc_taxi_analytics.fact_taxi_trips
WHERE payment_type IS NOT NULL
GROUP BY
    month,
    service_type,
    payment_type;
```

Пояснения:
- `SummingMergeTree` — движок для хранения агрегированных числовых показателей.
- `ORDER BY` — ключ сортировки и группировки при слиянии данных.
- `POPULATE` — заполняет представление данными, которые уже находились в исходной таблице на момент создания.
- `toStartOfMonth()` — преобразует дату поездки в начало соответствующего месяца.
- `assumeNotNull()` — убирает Nullable-обёртку у `payment_type`. Перед этим NULL исключаются условием `WHERE`.

### 3. Проверка содержимого Materialized View

```sql
SELECT
    month,
    service_type,
    payment_type,
    sum(trips_count) AS trips_count,
    sum(total_amount) AS total_amount
FROM nyc_taxi_analytics.mv_monthly_payment_summary
GROUP BY
    month,
    service_type,
    payment_type
ORDER BY
    month,
    service_type,
    payment_type;
```

Запрос показывает агрегированные данные по месяцам, сервисам Yellow и Green и типам оплаты.

Для корректного получения итоговых значений используется `sum()`, поскольку `SummingMergeTree` может хранить несколько частей с одинаковым ключом до фонового слияния.

### 4. Проверка общих показателей

```sql
SELECT
    sum(trips_count) AS total_trips,
    round(sum(total_amount), 2) AS total_amount
FROM nyc_taxi_analytics.mv_monthly_payment_summary;
```

**Результат выполнения:**

| Показатель | Значение |
|---|---:|
| total_trips | 12 943 193 |
| total_amount | 354 859 704.84 |

### 5. Проверка корректности данных

Результаты сверены с исходными данными:

| Сервис | Общая сумма total_amount |
|---|---:|
| Yellow | 348 839 761.06 |
| Green | 6 019 943.78 |
| **Итого** | **354 859 704.84** |

Общее количество поездок также совпало с количеством строк исходной таблицы `fact_taxi_trips` — 12 943 193.

### 6. Вывод

Создано материализованное представление `mv_monthly_payment_summary` с использованием движка `SummingMergeTree` и параметра `POPULATE`.

Представление успешно заполнено существующими данными из `fact_taxi_trips`.

Проверка подтвердила совпадение общего количества поездок и суммы платежей с исходными данными.

Таким образом, создание и первоначальное заполнение Materialized View выполнено успешно.

## 5. Column Statistics и Parallel Replicas

**Column Statistics**

Проверены настройки ClickHouse:
- `use_statistics = 1`
- `allow_statistic_optimize = 1`
- `materialize_statistics_on_insert = 1`
- `allow_experimental_statistics = 1` — включена в текущей SQL-сессии.

Для столбца `pulocationid` создана и материализована статистика типа `tdigest`:

```sql
ALTER TABLE nyc_taxi_analytics.fact_taxi_trips
ADD STATISTICS pulocationid TYPE tdigest
SETTINGS allow_experimental_statistics = 1;

ALTER TABLE nyc_taxi_analytics.fact_taxi_trips
MATERIALIZE STATISTICS pulocationid
SETTINGS allow_experimental_statistics = 1;
```

Проверка через `SHOW CREATE TABLE` подтвердила наличие:

```sql
pulocationid Int32 STATISTICS(tdigest)
```

**Parallel Replicas**

Проверена конфигурация кластера:
- 1 shard;
- 1 replica;
- один узел `localhost`;
- таблица использует `MergeTree`, а не `ReplicatedMergeTree`.

Parallel Replicas не настраивались, поскольку текущая односерверная конфигурация не предоставляет необходимой инфраструктуры для распределённого параллельного чтения.

**Результат:** Column Statistics успешно созданы. Возможность использования Parallel Replicas проверена, но в текущей конфигурации не реализуется.


## Проверка результатов DAG incremental_n_days_metrics_processor

Запрос для проверки ежедневных метрик Yellow и Green за первые пять дней января 2023 года:

```sql
SELECT
    date,
    taxi_type,
    trip_count,
    total_revenue,
    avg_fare,
    avg_distance,
    avg_tip
FROM default.daily_taxi_metrics
WHERE date BETWEEN '2023-01-01' AND '2023-01-05'
ORDER BY date, taxi_type;
```

**Результат проверки:**

Получено 10 строк:
- 5 строк для Yellow;
- 5 строк для Green.

Все даты с 1 по 5 января 2023 года представлены для обоих типов такси.

**Фактические результаты:**

| Дата | Тип | Поездки | Выручка |
|---|---|---:|---:|
| 01.01.2023 | Green | 1 348 | 31 333.69 |
| 01.01.2023 | Yellow | 72 953 | 2 271 129.38 |
| 02.01.2023 | Green | 1 452 | 31 175.62 |
| 02.01.2023 | Yellow | 62 813 | 1 985 138.98 |
| 03.01.2023 | Green | 1 960 | 42 216.97 |
| 03.01.2023 | Yellow | 82 583 | 2 436 838.88 |
| 04.01.2023 | Green | 2 213 | 45 984.07 |
| 04.01.2023 | Yellow | 91 879 | 2 597 161.92 |
| 05.01.2023 | Green | 2 251 | 50 307.76 |
| 05.01.2023 | Yellow | 97 765 | 2 685 135.00 |

**Итог:** запись ежедневных метрик в `default.daily_taxi_metrics` проверена успешно.


## Проверка качества финального датасета (Data Quality)

### 1. Создание таблицы для логирования результатов

Результаты проверок качества данных сохраняются в отдельную таблицу `nyc_taxi_analytics.data_quality_logs`.

```sql
CREATE TABLE IF NOT EXISTS nyc_taxi_analytics.data_quality_logs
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
ORDER BY (check_time, run_id, check_name);
```

### 2. Основной запрос проверки качества

Запрос одновременно рассчитывает общее количество записей и количество нарушений по четырём условиям:

```sql
SELECT
    count() AS total_rows,
    countIf(service_type NOT IN ('yellow', 'green')) AS invalid_service_type,
    countIf(empty(source_file)) AS empty_source_file,
    countIf(dropoff_datetime <= pickup_datetime) AS invalid_trip_datetime,
    countIf(
        isNotNull(trip_distance)
        AND trip_distance < 0
    ) AS negative_trip_distance
FROM nyc_taxi_analytics.fact_taxi_trips;
```

Дополнительно DAG проверяет, что финальный датасет не пустой.

### 3. Просмотр результатов проверок

```sql
SELECT
    check_time,
    run_id,
    check_name,
    status,
    failed_rows,
    total_rows,
    details
FROM nyc_taxi_analytics.data_quality_logs
ORDER BY check_time DESC, check_name;
```

### 4. Анализ некорректного времени поездок

Запрос определяет количество поездок с нулевой и отрицательной продолжительностью в разрезе типа такси и исходного файла.

```sql
SELECT
    service_type,
    source_file,
    countIf(dropoff_datetime = pickup_datetime) AS zero_duration,
    countIf


### PostgreSQL Triggers — автоматическое обнаружение изменений

#### 1. Создание таблицы очереди

```sql
CREATE TABLE public.data_change_events
(
    event_id BIGSERIAL PRIMARY KEY,
    table_name TEXT NOT NULL,
    load_date DATE NOT NULL,
    operation TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT NOT NULL DEFAULT 'pending',
    processed_at TIMESTAMPTZ,
    error_message TEXT
);
```

Индекс для поиска необработанных событий:

```sql
CREATE INDEX idx_data_change_events_pending
ON public.data_change_events (created_at)
WHERE status = 'pending';
```

Уникальный индекс для предотвращения дублирования ожидающих событий:

```sql
CREATE UNIQUE INDEX idx_data_change_events_unique_pending
ON public.data_change_events (table_name, load_date)
WHERE status = 'pending';
```

#### 2. Принцип работы функций

Созданы функции:

- `public.capture_insert_dates()` — получает даты добавленных записей из `new_rows`.
- `public.capture_update_dates()` — получает даты из `old_rows` и `new_rows`.
- `public.capture_delete_dates()` — получает даты удалённых записей из `old_rows`.

Переходные таблицы позволяют функции работать сразу со всеми строками, затронутыми SQL-оператором.

Дата определяется по полю `pickup_datetime` с приведением времени к UTC и преобразованием в тип DATE.

Для UPDATE обрабатываются обе версии записи, чтобы при изменении даты поездки в очередь попадали и старая, и новая даты.

#### 3. Созданные триггеры

Триггеры создаются для обеих исходных таблиц.

Пример для Yellow Taxi:

```sql
CREATE TRIGGER trg_yellow_insert
AFTER INSERT ON public.yellow_taxi_trips
REFERENCING NEW TABLE AS new_rows
FOR EACH STATEMENT
EXECUTE FUNCTION public.capture_insert_dates();

CREATE TRIGGER trg_yellow_update
AFTER UPDATE ON public.yellow_taxi_trips
REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
FOR EACH STATEMENT
EXECUTE FUNCTION public.capture_update_dates();

CREATE TRIGGER trg_yellow_delete
AFTER DELETE ON public.yellow_taxi_trips
REFERENCING OLD TABLE AS old_rows
FOR EACH STATEMENT
EXECUTE FUNCTION public.capture_delete_dates();
```

Для Green Taxi созданы аналогичные триггеры:
- `trg_green_insert`;
- `trg_green_update`;
- `trg_green_delete`.

Они вызывают те же три функции, но работают с таблицей `public.green_taxi_trips`.

#### 4. Проверка созданных триггеров

```sql
SELECT
    tgname AS trigger_name,
    tgrelid::regclass AS source_table,
    pg_get_triggerdef(oid) AS trigger_definition
FROM pg_trigger
WHERE NOT tgisinternal
  AND tgname IN (
      'trg_yellow_insert',
      'trg_yellow_update',
      'trg_yellow_delete',
      'trg_green_insert',
      'trg_green_update',
      'trg_green_delete'
  )
ORDER BY source_table, trigger_name;
```

#### 5. Тестирование UPDATE

```sql
UPDATE public.yellow_taxi_trips
SET pickup_datetime = pickup_datetime
WHERE ctid = (
    SELECT ctid
    FROM public.yellow_taxi_trips
    LIMIT 1
);
```

#### 6. Проверка очереди событий

```sql
SELECT
    event_id,
    table_name,
    load_date,
    operation,
    status,
    created_at,
    processed_at,
    error_message
FROM public.data_change_events
ORDER BY event_id DESC;
```

#### 7. Результат тестирования

Для тестового события №2 получен результат:

| Поле | Значение |
|---|---|
| event_id | 2 |
| table_name | yellow_taxi_trips |
| load_date | 2023-01-01 |
| operation | UPDATE |
| status | processed |

Время завершения обработки: `2026-12-25 22:13:13.082 +0300`.

### 8. Полная реализация PL/pgSQL-функций

#### 8.1. Функция обработки INSERT

Функция `capture_insert_dates()` получает добавленные записи из переходной таблицы `new_rows`.

Для каждой уникальной даты `pickup_datetime` создаётся событие в очереди.

```sql
CREATE OR REPLACE FUNCTION public.capture_insert_dates()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO public.data_change_events
    (
        table_name,
        load_date,
        operation
    )
    SELECT
        TG_TABLE_NAME,
        (pickup_datetime AT TIME ZONE 'UTC')::date,
        TG_OP
    FROM new_rows
    WHERE pickup_datetime IS NOT NULL
    GROUP BY (pickup_datetime AT TIME ZONE 'UTC')::date
    ON CONFLICT (table_name, load_date)
    WHERE status = 'pending'
    DO UPDATE SET
        operation = EXCLUDED.operation,
        created_at = NOW();

    RETURN NULL;
END;
$$;
```

**Пояснение:**
- `TG_TABLE_NAME` — имя таблицы, в которой произошло изменение.
- `TG_OP` — тип операции, в данном случае INSERT.
- `new_rows` — набор новых записей.
- `AT TIME ZONE 'UTC'` — приведение времени к UTC перед определением даты.
- `GROUP BY` — группировка записей по уникальным датам.
- `ON CONFLICT` — обновление существующего ожидающего события вместо создания дубликата.
- `RETURN NULL` — функция используется statement-level триггером и не изменяет отдельную строку.

#### 8.2. Функция обработки UPDATE

Функция `capture_update_dates()` учитывает значения до и после изменения.

Это особенно важно, если UPDATE меняет дату поездки: тогда необходимо повторно обработать обе даты.

```sql
CREATE OR REPLACE FUNCTION public.capture_update_dates()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO public.data_change_events
    (
        table_name,
        load_date,
        operation
    )
    SELECT
        TG_TABLE_NAME,
        changed.load_date,
        TG_OP
    FROM
    (
        SELECT
            (pickup_datetime AT TIME ZONE 'UTC')::date AS load_date
        FROM old_rows
        WHERE pickup_datetime IS NOT NULL

        UNION

        SELECT
            (pickup_datetime AT TIME ZONE 'UTC')::date AS load_date
        FROM new_rows
        WHERE pickup_datetime IS NOT NULL
    ) AS changed
    ON CONFLICT (table_name, load_date)
    WHERE status = 'pending'
    DO UPDATE SET
        operation = EXCLUDED.operation,
        created_at = NOW();

    RETURN NULL;
END;
$$;
```

**Пояснение:**
- `old_rows` содержит значения до UPDATE.
- `new_rows` содержит значения после UPDATE.
- `UNION` объединяет даты и исключает повторяющиеся значения.
- Для каждой затронутой даты создаётся или обновляется событие.
- `TG_OP` фиксирует тип операции UPDATE.

Таким образом, если поездка была перенесена с одной даты на другую, в очередь попадут обе даты.

#### 8.3. Функция обработки DELETE

Функция `capture_delete_dates()` получает удалённые записи из переходной таблицы `old_rows`.

Она определяет даты удалённых поездок и добавляет их в очередь.

```sql
CREATE OR REPLACE FUNCTION public.capture_delete_dates()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO public.data_change_events
    (
        table_name,
        load_date,
        operation
    )
    SELECT
        TG_TABLE_NAME,
        (pickup_datetime AT TIME ZONE 'UTC')::date,
        TG_OP
    FROM old_rows
    WHERE pickup_datetime IS NOT NULL
    GROUP BY (pickup_datetime AT TIME ZONE 'UTC')::date
    ON CONFLICT (table_name, load_date)
    WHERE status = 'pending'
    DO UPDATE SET
        operation = EXCLUDED.operation,
        created_at = NOW();

    RETURN NULL;
END;
$$;
```

**Пояснение:**
- `old_rows` содержит записи до удаления.
- Для каждой уникальной даты определяется необходимость повторной обработки.
- `TG_OP` фиксирует тип операции DELETE.
- Событие добавляется в очередь или обновляет уже существующее ожидающее событие.

#### 8.4. Общий принцип работы функций

Все три функции используют одинаковую таблицу очереди `public.data_change_events`.

| Операция | Переходная таблица | Что определяется |
|---|---|---|
| INSERT | new_rows | Даты добавленных поездок |
| UPDATE | old_rows + new_rows | Старые и новые даты поездок |
| DELETE | old_rows | Даты удалённых поездок |

Функции не выполняют загрузку данных самостоятельно. Их задача — зарегистрировать изменение и передать информацию в очередь.

Дальнейшая обработка выполняется средствами Apache Airflow.