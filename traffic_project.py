from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
import pandas as pd
import sqlite3
import os


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
}


def check_file_exists(file_path):
    """
    Проверка наличия файла.

    Функция принимает путь к файлу и проверяет, существует ли файл по указанному пути.
    Если файл не найден, выбрасывается исключение FileNotFoundError.

    Аргументы:
        file_path (str): Путь к проверяемому файлу.

    Исключения:
        FileNotFoundError: Выбрасывается, если файл отсутствует по указанному пути.
    """
    if not os.path.exists(file_path):
        # Если файл не найден, выбрасывается исключение с указанием пути
        raise FileNotFoundError(f"Файл {file_path} не найден.")


def validate_columns(file_path):
    """
    Проверка наличия обязательных столбцов в файле.

    Функция загружает CSV-файл, проверяет наличие необходимых столбцов
    и выбрасывает исключение, если каких-либо столбцов не хватает.

    Аргументы:
        file_path (str): Путь к файлу, который необходимо проверить.

    Исключения:
        ValueError: Выбрасывается, если отсутствуют обязательные столбцы.

    Логика работы:
    1. Читаем файл с помощью pandas.
    2. Определяем список обязательных столбцов.
    3. Сравниваем обязательные столбцы с реальными столбцами из файла.
    4. Если каких-то столбцов не хватает, выбрасываем исключение с их перечнем.
    """
    # Чтение CSV-файла
    df = pd.read_csv(file_path)
    
    # Список обязательных столбцов
    required_columns = [
        'Интервал дат визита', 'Визиты', 'Посетители', 'Просмотры',
        'Доля новых посетителей', 'Отказы', 'Глубина просмотра', 'Время на сайте'
    ]
    
    # Поиск отсутствующих столбцов
    missing_columns = [col for col in required_columns if col not in df.columns]
    
    # Если отсутствуют обязательные столбцы, выбрасываем исключение
    if missing_columns:
        raise ValueError(f"Не хватает столбцов: {', '.join(missing_columns)}")


def validate_data_quality(file_path):
    """
    Проверка данных на пустоту и корректность.

    Функция выполняет несколько проверок для оценки качества данных:
    1. Проверяет, что файл не пустой.
    2. Проверяет отсутствие пропусков в ключевых столбцах.
    3. Убеждается, что значения в столбце с датами корректны.
    4. Проверяет, что в столбце с количеством визитов нет отрицательных значений.

    Аргументы:
        file_path (str): Путь к файлу, который необходимо проверить.

    Исключения:
        ValueError: Выбрасывается при обнаружении проблем с данными.

    Логика работы:
    1. Загружаем CSV-файл в DataFrame.
    2. Удаляем первую строку, если она содержит ненужные мета-данные (например, заголовки групп).
    3. Выполняем последовательные проверки на пустоту, пропуски и корректность данных.
    """
    # Чтение данных из файла
    df = pd.read_csv(file_path)
    
    # Удаляем первую строку (предполагается, что это мета-данные или общая информация)
    df = df.iloc[1:]
    
    # Проверка, что файл не пустой
    if df.empty:
        raise ValueError("Файл пустой.")
    
    # Проверка на наличие пропусков в ключевых столбцах
    if df['Интервал дат визита'].isnull().any() or df['Визиты'].isnull().any():
        raise ValueError("В данных есть пропуски в столбцах 'Интервал дат визита' или 'Визиты'.")
    
    # Проверка корректности значений в столбце с датами
    if not pd.to_datetime(df['Интервал дат визита'], errors='coerce').notna().all():
        raise ValueError("Некорректные значения в столбце 'Интервал дат визита'.")
    
    # Проверка на отрицательные значения в столбце 'Визиты'
    if (df['Визиты'] < 0).any():
        raise ValueError("Столбец 'Визиты' содержит отрицательные значения.")


def preprocess_data(input_file, output_file):
    """
    Обработка данных.

    Функция выполняет очистку и преобразование данных:
    1. Преобразует столбец с датами в формат datetime.
    2. Фильтрует данные по году.
    3. Добавляет новые метрики:
        - месяц визита.
        - день недели.
        - новые метрики, такие как среднее количество визитов, и общая сумма визитов по каждому пользователю.
    4. Сохраняет очищенные и преобразованные данные в новый файл.

    Аргументы:
        input_file (str): Путь к входному CSV-файлу с необработанными данными.
        output_file (str): Путь к выходному CSV-файлу для сохранения обработанных данных.

    Логика работы:
    1. Чтение данных из файла.
    2. Очистка и преобразование данных.
    3. Добавление новых метрик для дальнейшего анализа.
    4. Сохранение данных в новый файл.
    """
    # Чтение данных из входного файла
    df = pd.read_csv(input_file)

    # Удаление первой строки (если она содержит ненужные данные или заголовки)
    df = df.iloc[1:]

    # Преобразование столбца с датами в формат datetime
    df['Интервал дат визита'] = pd.to_datetime(df['Интервал дат визита'], format='%Y-%m-%d')  

    # Фильтрация данных по году 2024
    df = df[df['Интервал дат визита'].dt.year == 2026]

    # Добавление новых метрик
    df['month'] = df['Интервал дат визита'].dt.month  # Месяц визита
    df['weekday'] = df['Интервал дат визита'].dt.day_name()  # День недели визита

    #среднее количество визитов по месяцам
    df['average_visits_for_month'] = df.groupby('month')['Визиты'].transform('mean')

    # Конверсия из просмотра в визиты
    df['conversion_rate'] = round(df['Визиты'] / df['Просмотры'] * 100, 2)  # Коэффициент вовлеченности

    # Кол-во секунд на сайте
    df['seconds_on_site'] = pd.to_timedelta(df['Время на сайте']).dt.total_seconds()

    # Словарь с соответствием старых и новых названий столбцов
    column_mapping = {
        'Интервал дат визита': 'visit_date',
        'Визиты': 'visits',
        'Посетители': 'visitors',
        'Просмотры': 'pageviews',
        'Доля новых посетителей': 'new_visitor_ratio',
        'Отказы': 'bounce_rate',
        'Глубина просмотра': 'depth_of_view',
        'Время на сайте': 'time_on_site',
        'month': 'month',
        'weekday': 'weekday',
        'average_visits_for_month': 'average_visits_for_month',
        'conversion_rate': 'conversion_rate',
        'seconds_on_site': 'seconds_on_site'
    }

    # Переименование столбцов
    df = df.rename(columns=column_mapping)

    # Сохранение обработанных данных в выходной файл
    df.to_csv(output_file, index=False)


def check_processed_file(output_file):
    """
    Проверка преобразованного файла.

    Функция выполняет несколько проверок преобразованного файла:
    1. Проверяет, существует ли файл по указанному пути.
    2. Проверяет, что файл не пустой.
    3. Проверяет наличие обязательных столбцов, которые должны быть добавлены в ходе обработки данных.

    Аргументы:
        output_file (str): Путь к преобразованному CSV-файлу.

    Исключения:
        - FileNotFoundError, если файл не найден.
        - ValueError, если файл пуст или не содержит обязательных столбцов.
    """
    
    # Проверка существования файла
    if not os.path.exists(output_file):
        raise FileNotFoundError(f"Преобразованный файл {output_file} не найден.")
    
    # Чтение данных из преобразованного файла
    df = pd.read_csv(output_file)

    # Проверка, что файл не пуст
    if df.empty:
        raise ValueError("Преобразованный файл пустой.")
    
    # Проверка наличия обязательных столбцов
    if ('month' not in df.columns or 'weekday' not in df.columns or 'average_visits_for_month' not in df.columns
            or 'conversion_rate' not in df.columns or 'seconds_on_site' not in df.columns):
        raise ValueError("В преобразованном файле не хватает обязательных столбцов 'month', 'weekday', 'average_visits_for_month', 'conversion_rate' или 'second_on_site'.")



def init_db(db_path):
    """
    Инициализация базы данных SQLite.

    Функция выполняет следующие действия:
    1. Создает соединение с базой данных по указанному пути.
    2. Создает таблицу в базе данных, если она не существует.
    3. Выполняет команду для создания таблицы с определенной схемой.
    4. Закрывает соединение с базой данных после выполнения операции.

    Аргументы:
        db_path (str): Путь к базе данных SQLite, куда будет создана таблица.
    """
    
    # Устанавливаем соединение с базой данных SQLite по указанному пути
    conn = sqlite3.connect(db_path)

    # Создаем курсор для выполнения SQL-запросов
    cursor = conn.cursor()

    cursor.execute('''
        DROP TABLE IF EXISTS visits_data;
    ''')

    # SQL-запрос для создания таблицы, если она не существует
    cursor.execute('''
        CREATE TABLE visits_data (
            visit_date DATE NOT NULL,  -- Интервал дат визита
            visits INTEGER NOT NULL,  -- Количество визитов
            visitors INTEGER NOT NULL,  -- Количество посетителей
            pageviews INTEGER NOT NULL,  -- Количество просмотров
            new_visitor_ratio REAL NOT NULL,  -- Доля новых посетителей
            bounce_rate REAL NOT NULL,  -- Коэффициент отказов
            depth_of_view REAL NOT NULL,  -- Глубина просмотра
            time_on_site TEXT NOT NULL,  -- Время, проведенное на сайте (строковый формат)
            month INTEGER NOT NULL,  -- Месяц визита
            weekday TEXT NOT NULL,  -- День недели
            average_visits_for_month REAL NOT NULL,  -- Среднее количество визитов за месяц
            conversion_rate REAL NOT NULL,  -- Коэффициент конверсии
            seconds_on_site REAL NOT NULL  -- Время на сайте в секундах
        );
    ''')

    # Подтверждаем изменения и записываем их в базу данных
    conn.commit()

    # Закрываем соединение с базой данных
    conn.close()


def load_data_to_db(db_path, processed_file):
    """
    Загрузка обработанных данных в таблицу базы данных SQLite.

    Функция выполняет следующие действия:
    1. Открывает соединение с базой данных.
    2. Загружает данные из обработанного файла (CSV) в таблицу.
    3. Закрывает соединение с базой данных.

    Аргументы:
        db_path (str): Путь к базе данных SQLite.
        processed_file (str): Путь к файлу с обработанными данными (CSV).
    """
    
    # Открываем соединение с базой данных
    conn = sqlite3.connect(db_path)

    # Читаем данные из обработанного CSV файла в DataFrame
    df = pd.read_csv(processed_file)

    # Загружаем данные в таблицу 'visits_data' в базе данных
    df.to_sql('visits_data', conn, if_exists='append', index=False)

    # Подтверждаем изменения и записываем их в базу данных
    conn.commit()

    # Закрываем соединение с базой данных
    conn.close()



def check_table_data(db_path):
    """Функция для выполнения запроса и проверки таблицы."""
    
    # Подключаемся к базе данных SQLite по указанному пути
    conn = sqlite3.connect(db_path)
    
    # Создаем курсор для выполнения SQL-запросов
    cursor = conn.cursor()

    # Выполнение SELECT запроса, чтобы получить количество строк в таблице 'visits_data'
    cursor.execute("SELECT COUNT(*) FROM visits_data;")
    
    # Получаем результат запроса, который возвращает кортеж с числом строк в таблице
    row_count = cursor.fetchone()[0]  # Получаем количество строк в таблице

    # Проверка, если таблица пуста (нет данных)
    if row_count == 0:
        # Если таблица пуста, выбрасываем исключение с соответствующим сообщением
        raise ValueError("Таблица 'visits_data' пуста.")

    # Выполняем дополнительный запрос для получения информации о столбцах таблицы
    cursor.execute("PRAGMA table_info(visits_data);")
    
    # Извлекаем имена всех столбцов из результатов запроса
    columns = [column[1] for column in cursor.fetchall()]  # Получаем имена столбцов

    # Список обязательных столбцов, которые должны присутствовать в таблице
    required_columns = ['visit_date', 'visits', 'visitors', 'pageviews', 'new_visitor_ratio', 
                        'bounce_rate', 'depth_of_view', 'time_on_site', 'month', 'weekday', 
                        'average_visits_for_month', 'conversion_rate', 'seconds_on_site']

    # Проверка на отсутствие обязательных столбцов
    missing_columns = [col for col in required_columns if col not in columns]

    # Если какие-либо обязательные столбцы отсутствуют, выбрасываем исключение с их списком
    if missing_columns:
        raise ValueError(f"Отсутствуют обязательные столбцы: {', '.join(missing_columns)}")

    # Закрываем соединение с базой данных
    conn.close()



# Определяем сам DAG
with DAG(
    'traffic_pipeline',  # Название пайплайна
    default_args=default_args,  # Стандартные аргументы
    description='Пайплайн для обработки файла',  # Описание
    schedule_interval=None,  # Пайплайн не будет запускаться по расписанию
    start_date=days_ago(1),  # Начальная дата запуска
    catchup=False,  # Не выполнять пропущенные запуски
) as dag:

    # Пути к исходному и выходному файлам, а также к базе данных
    INPUT_FILE = '/root/airflow/dags/project_traffic/result_analyst/Traffic-2026-02-21-2026-03-20.csv'
    OUTPUT_FILE = '/root/airflow/dags/project_traffic/result_analyst/processed_data.csv'
    db_path = '/root/airflow/dags/project_traffic/result_analyst/traffic.db'

    # Задача для проверки наличия исходного файла
    check_file_task = PythonOperator(
        task_id='check_file_exists',
        python_callable=check_file_exists,  # Функция для проверки файла
        op_args=[INPUT_FILE],  # Параметры для функции
    )

    # Задача для валидации столбцов в исходном файле
    validate_columns_task = PythonOperator(
        task_id='validate_columns',
        python_callable=validate_columns,  # Функция для проверки столбцов
        op_args=[INPUT_FILE],  # Параметры для функции
    )

    # Задача для проверки качества данных в исходном файле
    validate_data_quality_task = PythonOperator(
        task_id='validate_data_quality',
        python_callable=validate_data_quality,  # Функция для проверки качества данных
        op_args=[INPUT_FILE],  # Параметры для функции
    )

    # Задача для предобработки данных (очистка, фильтрация)
    preprocess_task = PythonOperator(
        task_id='preprocess_data',
        python_callable=preprocess_data,  # Функция для предобработки данных
        op_args=[INPUT_FILE, OUTPUT_FILE],  # Параметры для функции
    )

    # Задача для проверки наличия обработанных данных
    check_processed_file_task = PythonOperator(
        task_id='check_processed_file',
        python_callable=check_processed_file,  # Функция для проверки обработанных данных
        op_args=[OUTPUT_FILE],  # Параметры для функции
    )

    # Задача для инициализации базы данных
    init_db_task = PythonOperator(
        task_id='init_db',
        python_callable=init_db,  # Функция для инициализации базы данных
        op_args=[db_path],  # Параметры для функции
    )

    # Задача для загрузки обработанных данных в базу данных
    load_to_db_task = PythonOperator(
        task_id='load_data_to_db',
        python_callable=load_data_to_db,  # Функция для загрузки данных в базу
        op_args=[db_path, OUTPUT_FILE],  # Параметры для функции
    )

    # Задача для проверки данных в базе данных
    check_table_data_task = PythonOperator(
        task_id='check_table_data',
        python_callable=check_table_data,  # Функция для проверки таблицы
        op_args=[db_path],  # Параметры для функции
        dag=dag,
    )

    # Пустые таски для начала и конца пайплайна
    start_task = PythonOperator(
        task_id='start',  # Название задачи
        python_callable=lambda: print("Пайплайн стартовал"),  # Псевдо-функция для старта
        dag=dag,
    )

    end_task = PythonOperator(
        task_id='end',  # Название задачи
        python_callable=lambda: print("Пайплайн завершен"),  # Псевдо-функция для завершения
        dag=dag,
    )

    # Последовательность выполнения задач
    start_task >> check_file_task >> validate_columns_task >> validate_data_quality_task \
    >> preprocess_task >> check_processed_file_task >> init_db_task >> load_to_db_task \
    >> check_table_data_task >> end_task


