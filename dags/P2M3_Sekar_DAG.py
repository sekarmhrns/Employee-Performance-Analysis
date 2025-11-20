'''
=================================================
Milestone 3

Nama   : Sekar Meulu Mahrannisa  
Batch  : FTDS-HCK-031

Program ini dibuat untuk melakukan automatisasi proses extract, transform, dan load (ETL) data dari PostgreSQL ke ElasticSearch. 
Adapun dataset yang dipakai adalah dataset penjualan yang berisi informasi employee seperti keterangan dasar(umur, id) performance rating, worklife balance dll
Hasil akhir dari proses ini divisualisasikan dalam bentuk dashboard interaktif di Kibana untuk mendukung analisis data HR IBM.
=================================================
'''

import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from dateutil import parser
from elasticsearch import Elasticsearch


default_args= {
    'owner': 'Sekar',
    'start_date': datetime(2024, 11, 1), # sesuai instruksi mulai 1 Nov 2024
    "retries": 1,
}

with DAG(
    'P2M3_Sekar_DAG',
    description='loading data to postgres',
    schedule_interval='10-30/10 9 * * 6',
    default_args=default_args, 
    catchup=False) as dag:

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end')

    @task()
    def insert_to_db():

        '''
        Fungsi ini mengambil data dari PostgreSQL dan menyimpannya
        ke dalam file CSV mentah untuk proses lebih lanjut.

        Parameters:
         - Tidak ada parameter eksternal (konfigurasi database dihardcode di dalam function)

        Output:
         - File CSV 'P2M3_Sekar_raw.csv' di folder /opt/airflow/data

        Contoh penggunaan (dijalankan otomatis oleh DAG):
         insert_to_db()
        '''

        database = "airflow"
        username = "airflow"
        password = "airflow"
        host = "postgres"

        postgres_url = f"postgresql+psycopg2://{username}:{password}@{host}/{database}"

        engine = create_engine(postgres_url)
        conn = engine.connect()

        df = pd.read_sql('select* from tabel_m3', conn)
        df.to_csv('/opt/airflow/data/P2M3_Sekar_raw.csv', index=False)
        print("Success INSERT")

    @task()
    def preprocess_data():

        '''
        Fungsi ini melakukan data cleaning pada dataset mentah:
         - Normalisasi nama kolom
         - Handling missing values (numeric → mean, categorical → 'unknown')
         - Menghapus duplikasi data

        Parameters:
         - Tidak ada parameter eksternal (file input dibaca dari path default)

        Output:
         - File CSV 'P2M3_Sekar_clean.csv' di folder /opt/airflow/data

        Contoh penggunaan (dijalankan otomatis oleh DAG):
         preprocess_data()
        '''

        # pembacaan data mentah
        df = pd.read_csv('/opt/airflow/data/P2M3_Sekar_raw.csv')

        # Normalisasi nama kolom
        df.columns = (
        df.columns.str.strip()                  # hapus spasi depan/belakang
                 .str.lower()                   # ubah jadi lowercase
                 .str.replace(" ", "_")         # spasi → underscore
                 .str.replace(r"[^a-z0-9_]", "", regex=True)  # buang simbol aneh
        )

        # Handling missing values
        # numeric → isi mean
        num_cols = df.select_dtypes(include="number").columns
        df[num_cols] = df[num_cols].fillna(df[num_cols].mean())

        # non-numeric → isi 'unknown'
        cat_cols = df.select_dtypes(exclude="number").columns
        df[cat_cols] = df[cat_cols].fillna("unknown")

        # Drop duplicate
        df.drop_duplicates(inplace=True)

        # Simpan hasil cleaning
        print(df.head())
        df.to_csv('/opt/airflow/data/P2M3_Sekar_clean.csv', index=False)

    @task()
    def load_data():

        '''
        Fungsi ini memuat data hasil cleaning dari CSV dan mengindeksnya
        ke Elasticsearch agar dapat digunakan untuk analisis lebih lanjut
        di Kibana.

        Parameters:
         - Tidak ada parameter eksternal (file input dibaca dari path default)

        Output:
         - Data terindeks di Elasticsearch index 'data_hr'

        Contoh penggunaan (dijalankan otomatis oleh DAG):
         load_data()
        '''
        
        es = Elasticsearch("http://elasticsearch:9200")
        df = pd.read_csv('/opt/airflow/data/P2M3_Sekar_clean.csv')

        for i, row in df.iterrows():
            res = es.index(index="data_hr", id=i+1, body=row.to_dict())

    start >> insert_to_db() >> preprocess_data() >> load_data() >> end

