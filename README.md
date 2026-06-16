# Coffee Shop Sales Data Analytics & Dashboard

## Repository Outline
```
1. README.md - Penjelasan gambaran umum project
2. `images/` - Direktori tempat menyimpan gambar identitas, plots, dan kesimpulan
3. `P2M3_yosia_oscar_conceptual.txt` - File teks yang berisi jawaban dari Conceptual Problems 
4. `P2M3_yosia_oscar_DAG_graph.png` - Gambar dari graph visualisasi DAG Apache Airflow
5. `P2M3_yosia_oscar_DAG.py` - Script Python yang berisi definisi dan penjadwalan pipeline data menggunakan Apache  Airflow
6. `P2M3_yosia_oscar_data_clean.csv` - Dataset clean setelah proses data cleaning
7. `P2M3_yosia_oscar_data_raw.csv` - Dataset mentah
8. `P2M3_yosia_oscar_ddl.txt` - File berisi query SQL untuk pembuatan skema tabel di postgreSQL
9. `P2M3_yosia_oscar_GX.ipynb` - Jupyter Notebook yang berisi tahapan validasi dan quality control data menggunakan framework Great Expectations
```

## Problem Background
```
Industri coffee shop saat ini mengalami pertumbuhan yang sangat pesat seiring dengan meningkatnya minat dan gaya hidup konsumsi kopi di masyarakat. Tingginya persaingan antar coffee shop menuntut perusahaan untuk tidak hanya menyajikan produk berkualitas, tetapi juga mengelola operasional dengan tepat. Perusahaan perlu memahami pola penjualan dan customer behavior agar strategi bisnis yang dijalankan lebih efisien dan terarah. Karena, tanpa adanya visibilitas data yang baik, tim operasional akan kesulitan menetapkan strategi

Project ini bertujuan untuk menganalisis metrik utama transaksi guna membantu tim Operasional dan Marketing dalam menentukan strategi promosi, pengelolaan inventaris, dan peningkatan revenue secara keseluruhan
```

## Project Output
`Output utama dari project ini adalah Interactive Business Dashboard berbasis Kibana serta Data Quality Validation`

## Data
```
Sumber: Kaggle
URL: https://www.kaggle.com/datasets/navjotkaushal/coffee-sales-dataset
Column: 11
```
## Presentation Slide (Include Visualization)

[View Presentation Slide on Canva](https://canva.link/npguc4gic58i9zh)

## Method
```
1. Data Ingestion & Profiling
2. Data Validation & Quality Control
3. Data Aggregation & Analysis
4. Data Visualization
```

## Stacks
```
- Bahasa Pemrograman: Python
- Environment: Jupyter Notebook
- Data Manipulation & Analysis: Pandas, NumPy
- Data Validation: Great Expectations
- Database & Search Engine: Elasticsearch
- Dashboard & Visualization: Kibana
```