'''
=================================================
Milestone 3

Nama  : Yosia Oscar
Batch : HCK-039

Program ini dibuat untuk melakukan automatisasi pipeline data menggunakan Apache Airflow
Terdiri dari:
1. Fetch dari PostgreSQL
2. Data Cleaning (termasuk penambahan identifier id)
3. Post ke Elasticsearch
=================================================
'''

# import libraries
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine
from elasticsearch import Elasticsearch, helpers

# buat path dalam env airflow
RAW_CSV_PATH = '/opt/airflow/dags/P2M3_yosia_oscar_data_raw.csv'
CLEAN_CSV_PATH = '/opt/airflow/dags/P2M3_yosia_oscar_data_clean.csv'

def fetch_from_postgresql():
    '''
    function untuk penarikan data dari postgreSQL
    '''
    engine = create_engine(
        'postgresql+psycopg2://airflow:airflow@postgres:5432/postgres'
    )
    query = "SELECT * FROM public.table_m3;"

    df = pd.read_sql(query, engine)
    df.to_csv(RAW_CSV_PATH, index=False)

    print("penarikan data sukses")

def data_cleaning():
    '''
    function untuk data cleaning, terdapat:
        1. hapus duplikat
        2. normalisasi kolom sesuai dengan requirement soal (set ke lowercase, spasi jadi _, hapus simbol)
        3. handling missing values 
        4. menambahkan identifier id
        5. load clean data
    '''
    df = pd.read_csv(RAW_CSV_PATH)
    
    # delete duplikat
    df.drop_duplicates(inplace=True)
    
    # normalisasi nama kolom
    df.columns = df.columns.str.lower()
    df.columns = df.columns.str.replace(' ', '_')
    df.columns = df.columns.str.replace(r'[^\w\s]', '', regex=True)
    df.columns = df.columns.str.strip()
    
    # handling missing values dan replace menjadi Unknown
    for col in df.columns:
        if df[col].dtype == 'object':
            df[col].fillna('Unknown', inplace=True)
        else:
            df[col].fillna(0, inplace=True)
            
    # menambahkan identifier id
    # saya lakukan utk memenuhi GX pada bagian 'expect_column_values_to_be_unique'
    df['transaction_id'] = df['date'].astype(str) + "_" + df['time'].astype(str) + "_" + df['coffee_name'].astype(str)
    
    # load clean data ke .csv
    df.to_csv(CLEAN_CSV_PATH, index=False)
    print("cleaning dan load sukses")

def post_to_elasticsearch():
    '''
    function untuk connect ke elasticsearch dalam docker
    sekaligus post dengan methode insert bulk
    '''
    # connect elastic search
    es = Elasticsearch("http://elasticsearch:9200")
    df = pd.read_csv(CLEAN_CSV_PATH)
    
    # action utk keperluan helpers.bulks dari dataframe
    actions = [
        {
            "_index": "coffee_sales",
            "_source": record # variable utk satu baris data pada dataframe
        }
        for record in df.to_dict(orient='records')
    ]
    
    # execute insert bulk
    try:
        success_count, errors = helpers.bulk(es, actions)
        print(f"Task 3: Bulk insert selesai! Berhasil memasukkan {success_count} baris data ke Elasticsearch.")
    except Exception as e:
        print(f"proses gagal pada data {e}")

# konfigurasi DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 11, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'P2M3_yosia_oscar_DAG',
    default_args=default_args,
    description='Pipeline ETL Coffee Sales',
    schedule_interval='10,20,30 9 * * 6', # Sabtu jam 09:10, 09:20, 09:30
    catchup=False # menjalankan jadwal yang sudah lewat secara bersamaan
) as dag:

    # Definisi Task
    task_fetch = PythonOperator(
        task_id='Fetch_from_Postgresql',
        python_callable=fetch_from_postgresql
    )

    task_clean = PythonOperator(
        task_id='Data_Cleaning',
        python_callable=data_cleaning
    )

    task_post_es = PythonOperator(
        task_id='Post_to_Elasticsearch',
        python_callable=post_to_elasticsearch
    )

    # definisikan alur
    task_fetch >> task_clean >> task_post_es