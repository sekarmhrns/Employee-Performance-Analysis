# Analisis Performa Kinerja Karyawan

## Repository Outline
```
1. README.md - Penjelasan gambaran umum project.

2. dags/ – Script Airflow DAG untuk ETL pipeline.
- P2M3_Sekar_DAG.py – Script DAG utama ETL pipeline.

3. data/
- P2M3_Sekar_raw.csv – Dataset penjualan mentah.
- P2M3_Sekar_clean.csv – Dataset penjualan yang sudah dibersihkan.

4. images/ – Visualisasi dashboard dan hasil eksplorasi.
- Introduction & Objective.png – Identitas & tujuan project.
- Plot & Insight 01–06.png – Hasil visualisasi dan insight dari data.
- Conclusion.png – Ringkasan insight dan rekomendasi bisnis.

5. airflow_ES.yaml – Konfigurasi Airflow untuk koneksi ke Elasticsearch.

6. P2M3_Sekar_conceptual.txt – Jawaban pertanyaan conceptual project

7. P2M3_Sekar_DAG_graph.jpg – Ilustrasi workflow DAG.

8. P2M3_Sekar_ddl.txt – Syntax query tabel database.

9. P2M3_Sekar_GX.ipynb – Data Validation menggunakan Great Expectation.
```

## Problem Background
Perusahaan ingin menaikkan performa karyawan tetapi visibilitas terhadap pendorong kinerja (role, lembur, masa kerja, kepuasan, kompensasi) masih terbatas dan data HR tersebar/tidak konsisten. Projek ini membangun alur ETL→Validasi→NoSQL→Dashboard: melakukan data cleaning & standarisasi, validasi dengan Great Expectations, load ke Elasticsearch, lalu Exploratory Data Analysis menggunakan Kibana untuk memetakan pola untuk mengetahui improvement yang bisa dilakukan selanjutnya.

## Project Output
Output yang diharapkan data tervalidasi & terjadwal dan Dashboard kinerja yang menyorot area pengembangan prioritas.

## Data
Dataset didapatkan dari Kaggle, Dataset ini merupakan dataset fiksional yang dibuat oleh IBM data scientists.

| Item                 |                                          Nilai | Catatan                                   |
| -------------------- | ---------------------------------------------: | ----------------------------------------- |
| Jumlah baris         |                                          1,470 | 12 kolom terpilih (hasil cleaning)        |
| Jumlah kolom         |                                             12 | Seimbang numerik–kategorikal              |
| Komposisi Departemen | R&D **65.37%**, Sales **30.34%**, HR **4.29%** | Dominan R&D                               |
| Overtime (Yes)       |                                      **28.3%** | 71.7% No                                  |
| Performance Rating   |                 **3 = 84.63%**, **4 = 15.37%** | Skala ordinal (lebih tinggi = lebih baik) |

> Penjelasan singkal kolom pada dataset

| Kolom             | Tipe              | Deskripsi                         | Contoh / Rentang                          | Saran mapping NoSQL         |
| ----------------- | ----------------- | --------------------------------- | ----------------------------------------- | --------------------------- |
| EmployeeNumber    | Integer (ID)      | ID unik karyawan                  | 1–2068                                    | `keyword` (bisa jadi `_id`) |
| Age               | Integer           | Usia karyawan (tahun)             | 18–60                                     | `integer`                   |
| Department        | Kategorikal       | Unit kerja                        | R&D / Sales / HR                          | `keyword`                   |
| JobRole           | Kategorikal       | Jabatan spesifik                  | Sales Executive, Research Scientist, dll. | `keyword`                   |
| JobLevel          | Ordinal (1–5)     | Level/senioritas jabatan          | 1–5                                       | `integer`                   |
| MonthlyIncome     | Numerik           | Gaji bulanan (pra-pajak)          | 1,009–19,999                              | `float`/`integer`           |
| PercentSalaryHike | Integer (%)       | Persentase kenaikan gaji terakhir | 11–25                                     | `integer`                   |
| OverTime          | Kategorikal biner | Status lembur                     | Yes / No                                  | `keyword`                   |
| JobInvolvement    | Ordinal (1–4)     | Keterlibatan kerja                | 1–4                                       | `integer`                   |
| JobSatisfaction   | Ordinal (1–4)     | Kepuasan kerja                    | 1–4                                       | `integer`                   |
| WorkLifeBalance   | Ordinal (1–4)     | Keseimbangan kerja–hidup          | 1–4                                       | `integer`                   |
| PerformanceRating | Ordinal (3–4)     | Penilaian kinerja terakhir        | 3–4                                       | `integer`                   |


## Method
`Metode yang digunakan:

1. Data Cleaning – Menghapus duplikasi, menangani missing values, standarisasi field.

2. Data Validation (Great Expectations) – Memastikan data sesuai kualitas yang ditentukan.

3. ETL Pipeline (Airflow DAG) – Otomatisasi proses extract → clean → load ke Elasticsearch.

4. Dashboard Kibana – Visualisasi eksploratif untuk menemukan insight rekomendasi tindakan lanjutan.

5. Exploratory Data Analysis – Menghubungkan hasil eksplorasi data dengan pengetahuan HR.`

## Stacks
1. Programming Language & Tools: Python, SQL, Airflow, Kibana, Elasticsearch.

2. Library Python: pandas, numpy, psycopg2, Great Expectations.

3. Deployment & Workflow: Airflow DAG, Elasticsearch, Kibana Dashboard.

## Reference
- [Dataset](https://www.kaggle.com/datasets/pavansubhasht/ibm-hr-analytics-attrition-dataset)

---

**Referensi tambahan:**
- [Basic Writing and Syntax on Markdown](https://docs.github.com/en/get-started/writing-on-github/getting-started-with-writing-and-formatting-on-github/basic-writing-and-formatting-syntax)
- [Contoh readme](https://github.com/fahmimnalfrzki/Swift-XRT-Automation)
- [Another example](https://github.com/sanggusti/final_bangkit) (**Must read**)
- [Additional reference](https://www.freecodecamp.org/news/how-to-write-a-good-readme-file/)