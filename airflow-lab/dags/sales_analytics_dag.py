"""
DAG: Динамическая аналитика продаж с обогащением внешними данными
Schedule: Каждые 3 часа (0 */3 * * *)
Операторы/сенсоры: 8 различных типов
Архитектура: нелинейная с параллельными ветками
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.email import EmailOperator

import pandas as pd
import requests
import json
import os
import logging
from pathlib import Path
import io
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=1),
}

# Пути к файлам
CSV_PATH = '/opt/airflow/dags/data/ecommerce_transactions.csv'
REPORT_DIR = '/opt/airflow/dags/data/reports'
ARCHIVE_DIR = '/opt/airflow/dags/data/archives'

# DAG definition
dag = DAG(
    'sales_analytics_enrichment',
    default_args=default_args,
    description='Динамическая аналитика продаж с обогащением валют и погоды',
    schedule_interval='0 */3 * * *',  # Каждые 3 часа
    start_date=datetime(2026, 12, 18),
    catchup=False,
    tags=['sales', 'analytics', 'api', 'enrichment'],
    max_active_runs=1,
)

# ============================================
# ФУНКЦИИ ДЛЯ PYTHON OPERATORS
# ============================================

def load_csv_to_db(**context):
    """Загрузка CSV файла в таблицу sales_fact (быстрая версия через COPY)"""
    logger.info(f"Начинаем загрузку CSV из {CSV_PATH}")

    try:
        import io
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id='postgres_default')

        # Проверяем существование файла
        if not os.path.exists(CSV_PATH):
            raise FileNotFoundError(f"CSV файл не найден: {CSV_PATH}")

        # Читаем CSV
        df = pd.read_csv(CSV_PATH)
        logger.info(f"Прочитано {len(df)} строк из CSV")

        # Преобразуем типы данных (векторизованно, без iterrows)
        df['transaction_id'] = df['Transaction_ID'].astype(str)
        df['user_name'] = df['User_Name'].astype(str)
        df['age'] = df['Age'].astype(int)
        df['country'] = df['Country'].astype(str)
        df['product_category'] = df['Product_Category'].astype(str)
        df['amount_local'] = df['Amount_Local'].astype(float)
        df['currency'] = df['Currency'].astype(str)
        df['age_group'] = df['Age_Group'].astype(str)
        df['tx_date'] = pd.to_datetime(df['Transaction_Date']).dt.strftime('%Y-%m-%d')

        # Удаляем дубликаты внутри самого CSV (по transaction_id)
        before = len(df)
        df = df.drop_duplicates(subset=['transaction_id'], keep='first')
        duplicates_in_csv = before - len(df)
        if duplicates_in_csv:
            logger.warning(f"Удалено дубликатов внутри CSV: {duplicates_in_csv}")

        # Формируем CSV-буфер для COPY
        columns = [
            'transaction_id', 'user_name', 'age', 'country',
            'product_category', 'amount_local', 'currency',
            'age_group', 'tx_date'
        ]
        buffer = io.StringIO()
        df[columns].to_csv(buffer, index=False, header=False, sep='\t', na_rep='\\N')
        buffer.seek(0)

        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            # Временная таблица (удаляется автоматически при коммите)
            cur.execute("""
                CREATE TEMP TABLE tmp_sales_fact (LIKE sales_fact INCLUDING DEFAULTS)
                ON COMMIT DROP;
            """)

            # Быстрая загрузка в временную таблицу через COPY
            cur.copy_expert(
                """
                COPY tmp_sales_fact
                    (transaction_id, user_name, age, country, product_category,
                     amount_local, currency, age_group, tx_date)
                FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '\\N')
                """,
                buffer
            )

            # Переносим из временной таблицы в основную с игнорированием дубликатов
            cur.execute("""
                INSERT INTO sales_fact
                    (transaction_id, user_name, age, country, product_category,
                     amount_local, currency, age_group, tx_date)
                SELECT
                    transaction_id, user_name, age, country, product_category,
                    amount_local, currency, age_group, tx_date
                FROM tmp_sales_fact
                ON CONFLICT (transaction_id) DO NOTHING;
            """)

            # Получаем статистику
            cur.execute("SELECT COUNT(*) FROM tmp_sales_fact;")
            total_in_csv = cur.fetchone()[0]

            cur.execute("""
                SELECT COUNT(*) FROM sales_fact
                WHERE transaction_id IN (SELECT transaction_id FROM tmp_sales_fact);
            """)
            loaded = cur.fetchone()[0]

            conn.commit()
        finally:
            cur.close()
            conn.close()

        skipped = total_in_csv - loaded
        logger.info(f"Загружено: {loaded}, Пропущено (дубликаты в БД): {skipped}, Всего в CSV: {total_in_csv}")

        # Сохраняем статистику в XCom
        context['ti'].xcom_push(key='csv_stats', value={
            'loaded': loaded,
            'skipped': skipped,
            'total': total_in_csv
        })

        return {"status": "success", "loaded": loaded, "skipped": skipped}

    except Exception as e:
        logger.error(f"Ошибка загрузки CSV: {e}")
        raise


def load_exchange_rates(**context):
    """Загрузка актуальных курсов валют из API"""
    logger.info("Начинаем загрузку курсов валют...")
    
    try:
        # Бесплатный API без ключа
        url = "https://open.er-api.com/v6/latest/USD"
        logger.info(f"Запрос к API: {url}")
        
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        
        data = response.json()
        
        if data.get('result') != 'success':
            raise ValueError(f"API вернул ошибку: {data.get('error-type', 'unknown')}")
        
        rates = data.get('rates', {})
        logger.info(f"Получено курсов: {len(rates)}")
        
        # Фильтруем только нужные валюты
        needed_currencies = ['EUR', 'RUB', 'GBP', 'JPY', 'CNY', 'CAD', 'AUD', 'BRL', 'INR', 'USD']
        filtered_rates = {k: v for k, v in rates.items() if k in needed_currencies}
        logger.info(f"Отфильтровано курсов: {len(filtered_rates)}")
        
        # Сохраняем в XCom
        context['ti'].xcom_push(key='exchange_rates', value=filtered_rates)
        
        # Записываем в БД с UPSERT (защита от дубликатов)
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        for currency, rate in filtered_rates.items():
            sql = """
                INSERT INTO exchange_rates (currency_code, rate_to_usd, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (currency_code, updated_at) DO NOTHING
            """
            hook.run(sql, parameters=(currency, rate))
            logger.info(f"Записан курс {currency}: {rate}")
        
        # Проверяем, что данные записались
        check_sql = "SELECT COUNT(*) FROM exchange_rates"
        count = hook.get_first(check_sql)[0]
        logger.info(f"Всего записей в exchange_rates: {count}")
        
        if count == 0:
            raise ValueError("Курсы не записались в БД!")
        
        return {"status": "success", "currencies_loaded": len(filtered_rates)}
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Ошибка HTTP-запроса: {e}")
        raise
    except ValueError as e:
        logger.error(f"Ошибка парсинга ответа API: {e}")
        raise
    except Exception as e:
        logger.error(f"Неожиданная ошибка: {e}")
        raise


def load_weather_data(**context):
    """Загрузка погоды для стран из country_capitals"""
    logger.info("Начинаем загрузку погодных данных...")
    
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Получаем список стран с координатами
        sql = "SELECT country, latitude, longitude FROM country_capitals"
        countries = hook.get_records(sql)
        
        weather_results = []
        
        for country, lat, lon in countries:
            try:
                # Open-Meteo API (бесплатный, без ключа)
                url = f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current_weather=true"
                response = requests.get(url, timeout=10)
                response.raise_for_status()
                data = response.json()
                
                current_weather = data.get('current_weather', {})
                temperature = current_weather.get('temperature', 0)
                weather_code = current_weather.get('weathercode', 0)
                
                # Записываем в БД
                insert_sql = """
                    INSERT INTO weather_data (country, temperature, weather_code)
                    VALUES (%s, %s, %s)
                """
                hook.run(insert_sql, parameters=(country, temperature, weather_code))
                
                weather_results.append({
                    'country': country,
                    'temperature': temperature,
                    'weather_code': weather_code
                })
                
                logger.info(f"Погода для {country}: {temperature}°C")
                
            except Exception as e:
                logger.warning(f"Ошибка загрузки погоды для {country}: {e}")
        
        context['ti'].xcom_push(key='weather_data', value=weather_results)
        return {"status": "success", "countries_loaded": len(weather_results)}
        
    except Exception as e:
        logger.error(f"Ошибка загрузки погоды: {e}")
        raise


def analyze_segments(**context):
    """Анализ сегментов клиентов"""
    logger.info("Начинаем анализ сегментов...")
    
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Агрегация по регионам и возрастным группам
        sql = """
            SELECT 
                c.region,
                s.age_group,
                COUNT(*) as tx_count,
                SUM(s.amount_usd) as total_spent,
                AVG(s.amount_usd) as avg_check
            FROM sales_fact_usd s
            JOIN country_dim c ON s.country = c.country
            GROUP BY c.region, s.age_group
            ORDER BY total_spent DESC
        """
        records = hook.get_records(sql)
        
        logger.info(f"Найдено {len(records)} сегментов")
        
        context['ti'].xcom_push(key='segment_data', value=records)
        return {"status": "success", "segments": len(records)}
        
    except Exception as e:
        logger.error(f"Ошибка анализа: {e}")
        raise


def generate_html_report(**context):
    """Генерация HTML-отчёта"""
    logger.info("Генерируем HTML-отчёт...")
    
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Получаем данные из XCom
        segment_data = context['ti'].xcom_pull(task_ids='analyze_segments', key='segment_data') or []
        exchange_rates = context['ti'].xcom_pull(task_ids='load_exchange_rates', key='exchange_rates') or {}
        weather_data = context['ti'].xcom_pull(task_ids='load_weather_data', key='weather_data') or []
        
        # Создаём директорию для отчётов
        os.makedirs(REPORT_DIR, exist_ok=True)
        
        # Генерируем HTML
        html = f"""
        <!DOCTYPE html>
        <html lang="ru">
        <head>
            <meta charset="UTF-8">
            <title>Отчёт по сегментации клиентов</title>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                h1 {{ color: #333; }}
                table {{ border-collapse: collapse; width: 100%; margin: 20px 0; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #4CAF50; color: white; }}
                tr:nth-child(even) {{ background-color: #f2f2f2; }}
                .section {{ margin: 30px 0; }}
            </style>
        </head>
        <body>
            <h1>📊 Отчёт по сегментации клиентов</h1>
            <p>Дата формирования: {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</p>
            
            <div class="section">
                <h2>💱 Актуальные курсы валют</h2>
                <table>
                    <tr><th>Валюта</th><th>Курс к USD</th></tr>
        """
        
        for currency, rate in exchange_rates.items():
            html += f"<tr><td>{currency}</td><td>{rate:.6f}</td></tr>\n"
        
        html += """
                </table>
            </div>
            
            <div class="section">
                <h2>🌤️ Погода в странах</h2>
                <table>
                    <tr><th>Страна</th><th>Температура (°C)</th><th>Код погоды</th></tr>
        """
        
        for weather in weather_data:
            html += f"<tr><td>{weather['country']}</td><td>{weather['temperature']}</td><td>{weather['weather_code']}</td></tr>\n"
        
        html += """
                </table>
            </div>
            
            <div class="section">
                <h2>📈 Сегментация по региону и возрасту</h2>
                <table>
                    <tr>
                        <th>№</th>
                        <th>Регион</th>
                        <th>Возрастная группа</th>
                        <th>Кол-во транзакций</th>
                        <th>Общая сумма ($)</th>
                        <th>Средний чек ($)</th>
                    </tr>
        """
        
        for idx, record in enumerate(segment_data, 1):
            region, age_group, tx_count, total_spent, avg_check = record
            html += f"""
                <tr>
                    <td>{idx}</td>
                    <td>{region}</td>
                    <td>{age_group}</td>
                    <td>{tx_count}</td>
                    <td>{total_spent:.2f}</td>
                    <td>{avg_check:.2f}</td>
                </tr>
            """
        
        html += """
                </table>
            </div>
        </body>
        </html>
        """
        
        # Сохраняем файл
        report_path = os.path.join(REPORT_DIR, f"report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.html")
        
        with open(report_path, 'w', encoding='utf-8') as f:
            f.write(html)
        
        logger.info(f"Отчёт сохранён: {report_path}")
        context['ti'].xcom_push(key='report_path', value=report_path)
        
        return {"status": "success", "path": report_path}
        
    except Exception as e:
        logger.error(f"Ошибка генерации отчёта: {e}")
        raise


def validate_outputs(**context):
    """Валидация всех выходных данных"""
    logger.info("Валидируем выходные данные...")
    
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Проверяем количество записей
        checks = {
            'sales_fact': "SELECT COUNT(*) FROM sales_fact",
            'sales_fact_usd': "SELECT COUNT(*) FROM sales_fact_usd",
            'exchange_rates': "SELECT COUNT(*) FROM exchange_rates",
            'weather_data': "SELECT COUNT(*) FROM weather_data"
        }
        
        results = {}
        for table, sql in checks.items():
            count = hook.get_first(sql)[0]
            results[table] = count
            logger.info(f"{table}: {count} записей")
            if count == 0:
                raise ValueError(f"Таблица {table} пуста!")
        
        # Проверяем наличие отчёта
        report_path = context['ti'].xcom_pull(task_ids='generate_html_report', key='report_path')
        if not report_path or not os.path.exists(report_path):
            raise FileNotFoundError("HTML-отчёт не найден!")
        
        context['ti'].xcom_push(key='validation_results', value=results)
        return True
        
    except Exception as e:
        logger.error(f"Ошибка валидации: {e}")
        return False


# ============================================
# ЗАДАЧИ DAG
# ============================================

# 1. FileSensor - проверка наличия CSV
check_csv = FileSensor(
    task_id='check_csv',
    filepath=CSV_PATH,
    poke_interval=30,
    timeout=300,
    dag=dag,
)

# 2. HttpSensor - проверка API валют
check_currency_api = HttpSensor(
    task_id='check_currency_api',
    http_conn_id='http_api',
    endpoint='/latest?base=USD',
    poke_interval=30,
    timeout=300,
    dag=dag,
)

# 3. SqlSensor - проверка БД
check_database = SqlSensor(
    task_id='check_database',
    conn_id='postgres_default',
    sql="SELECT 1",
    poke_interval=10,
    timeout=120,
    dag=dag,
)

# 4. PythonOperator - загрузка CSV в БД
load_csv_task = PythonOperator(
    task_id='load_csv_to_db',
    python_callable=load_csv_to_db,
    provide_context=True,
    dag=dag,
)

# 5. SQLExecuteQueryOperator - создание индексов
create_indexes = SQLExecuteQueryOperator(
    task_id='create_indexes',
    conn_id='postgres_default',
    sql="""
        CREATE INDEX IF NOT EXISTS idx_sales_fact_country ON sales_fact(country);
        CREATE INDEX IF NOT EXISTS idx_sales_fact_currency ON sales_fact(currency);
        CREATE INDEX IF NOT EXISTS idx_sales_fact_usd_country ON sales_fact_usd(country);
        CREATE INDEX IF NOT EXISTS idx_exchange_rates_currency ON exchange_rates(currency_code);
    """,
    dag=dag,
)

# 6. PythonOperator - загрузка курсов валют
load_exchange_rates_task = PythonOperator(
    task_id='load_exchange_rates',
    python_callable=load_exchange_rates,
    provide_context=True,
    dag=dag,
)

# 7. PythonOperator - загрузка погоды
load_weather_data_task = PythonOperator(
    task_id='load_weather_data',
    python_callable=load_weather_data,
    provide_context=True,
    dag=dag,
)

# 8. SQLExecuteQueryOperator - конвертация продаж в USD
convert_sales_to_usd = SQLExecuteQueryOperator(
    task_id='convert_sales_to_usd',
    conn_id='postgres_default',
    sql="""
        INSERT INTO sales_fact_usd (transaction_id, country, amount_usd, age_group, tx_date)
        SELECT 
            s.transaction_id,
            s.country,
            ROUND(s.amount_local * COALESCE(e.rate_to_usd, 1.0), 2),
            s.age_group,
            s.tx_date
        FROM sales_fact s
        LEFT JOIN (
            SELECT DISTINCT ON (currency_code) currency_code, rate_to_usd
            FROM exchange_rates
            ORDER BY currency_code, updated_at DESC
        ) e ON s.currency = e.currency_code
        WHERE s.transaction_id NOT IN (SELECT transaction_id FROM sales_fact_usd)
    """,
    dag=dag,
)

# 9. SQLExecuteQueryOperator - обогащение погодой
enrich_with_weather = SQLExecuteQueryOperator(
    task_id='enrich_with_weather',
    conn_id='postgres_default',
    sql="""
        INSERT INTO sales_fact_weather (transaction_id, country, amount_usd, age_group, temperature, weather_code, tx_date)
        SELECT 
            s.transaction_id,
            s.country,
            s.amount_usd,
            s.age_group,
            w.temperature,
            w.weather_code,
            s.tx_date
        FROM sales_fact_usd s
        LEFT JOIN weather_data w ON s.country = w.country
        WHERE s.transaction_id NOT IN (SELECT transaction_id FROM sales_fact_weather)
    """,
    dag=dag,
)

# 10. PythonOperator - анализ сегментов
analyze_segments_task = PythonOperator(
    task_id='analyze_segments',
    python_callable=analyze_segments,
    provide_context=True,
    dag=dag,
)

# 11. PythonOperator - генерация HTML-отчёта
generate_report_task = PythonOperator(
    task_id='generate_html_report',
    python_callable=generate_html_report,
    provide_context=True,
    dag=dag,
)

# 12. BashOperator - подготовка архива
prepare_archive = BashOperator(
    task_id='prepare_archive',
    bash_command=f'''
        mkdir -p {ARCHIVE_DIR}
        tar -czf {ARCHIVE_DIR}/reports_$(date +%Y%m%d_%H%M%S).tar.gz {REPORT_DIR}/
        echo "Архив создан"
    ''',
    dag=dag,
)

# 13. PythonSensor - валидация результатов
validate_outputs_task = PythonSensor(
    task_id='validate_outputs',
    python_callable=validate_outputs,
    poke_interval=10,
    timeout=60,
    dag=dag,
)

# 14. EmailOperator - отправка отчёта
send_email = EmailOperator(
    task_id='send_email',
    to='torbell1337@gmail.com',  # Замените на ваш email
    subject='Отчёт по сегментации клиентов - {{ ds }}',
    html_content='<h2>Отчёт по сегментации клиентов</h2><p>Дата: {{ ds }}</p><p>Файл прикреплён.</p>',
    files=['{{ ti.xcom_pull(task_ids="generate_html_report", key="report_path") }}'],
    dag=dag,
)

# ============================================
# ЗАВИСИМОСТИ (НЕЛИНЕЙНАЯ АРХИТЕКТУРА)
# ============================================

# Параллельные сенсоры
[check_csv, check_currency_api, check_database] >> load_csv_task

# Последовательная загрузка и индексация
load_csv_task >> create_indexes

# Параллельная загрузка внешних данных
create_indexes >> [load_exchange_rates_task, load_weather_data_task]

# Конвертация и обогащение (параллельно)
load_exchange_rates_task >> convert_sales_to_usd
load_weather_data_task >> enrich_with_weather

# Анализ после обогащения
[convert_sales_to_usd, enrich_with_weather] >> analyze_segments_task

# Генерация отчёта и архивация (параллельно)
analyze_segments_task >> [generate_report_task, prepare_archive]

# Валидация после генерации
[generate_report_task, prepare_archive] >> validate_outputs_task

# Отправка после валидации
validate_outputs_task >> send_email