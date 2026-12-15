# NYC Taxi Demand Forecasting: Pipeline Big Data Medallion + Predictive Analytics dengan PySpark

Proyek Akhir Mata Kuliah **Analisis Big Data** — Program Studi Informatika, Universitas Muhammadiyah Malang.

---

## Anggota Kelompok
- Agus Susanto – 202310370311373
- Boby Yohansyah – 202310370311374

---

## Deskripsi Proyek
Proyek ini menyimulasikan pipeline **Big Data end-to-end** berbasis arsitektur **Lakehouse Medallion** (`Bronze → Silver + Quarantine/DLQ → Gold → Serving/ML`) menggunakan **Apache Spark (`PySpark 3.5.10`)** dan **Delta Lake** untuk menyelesaikan kasus **Predictive Analytics** (*Spark MLlib*) pada domain transportasi perkotaan:

- **Pertanyaan Bisnis Utama (Prediktif):** Berapa jumlah permintaan perjalanan (*pickup*) Yellow Taxi di setiap zona NYC untuk **jam berikutnya ($t$)**?
- **Pertanyaan Pendukung (EDA):** Kapan jam/hari puncak permintaan, zona mana yang paling ramai, bagaimana pola *weekday* vs *weekend*, serta bagaimana pengaruh cuaca terhadap permintaan?
- **Pertanyaan Pendukung (Teknis):** Seberapa besar efisiensi penyimpanan kolumnar (**Parquet + Snappy/Zstd + partisi `year/month`**) dibandingkan format baris (**CSV**) dari sisi ukuran disk dan waktu eksekusi *query*?

### Sumber Data (Membuktikan Dimensi *Volume* & *Variety*)
1. **NYC TLC Yellow Taxi Trip Records (Jan–Jun 2024)** — format **Parquet** (**20.332.093 baris**, 326,10 MB terkompresi).
2. **NYC Taxi Zone Lookup** — format **CSV** (265 zona dan borough).
3. **Open-Meteo Historical Weather API (NYC, Jan–Jun 2024)** — format **JSON** (4.368 jam cuaca, zona waktu `America/New_York`).
4. **Kalender Hari Libur US/NY 2024** — pustaka `holidays` (14 hari libur resmi).

---

## Arsitektur Pipeline & Teknologi
```text
[SUMBER]                [BRONZE / Raw]             [SILVER / Cleansed]                [GOLD / Curated]              [SERVING]
NYC TLC Parquet  ──1──> bronze/trips/year=/month=/ ──2──> silver/trips/year=/month=/ ──3──> gold/demand_hourly/   ──4──> 8 Grafik EDA
Zone Lookup CSV  ─────> bronze/zone_lookup/         │     (snappy, broadcast join)          (zstd, Top 50 × jam)  ──5──> Spark MLlib (RF/GBT/LR)
Open-Meteo JSON  ─────> bronze/weather/             │                                 ──3b-> gold/features/       ──6──> Rekomendasi Armada
                        + ingestion_log.csv         └──invalid/duplikat──> quarantine/trips/ (DLQ)                ──7──> Demo Delta Time Travel
```

- **Engine:** Apache Spark (`PySpark 3.5.10`, mode `local[*]`, 2 vCPU, `spark.driver.memory=8g`, AQE aktif, `SEED=42`)
- **Storage Format:** Apache Parquet (`snappy` untuk Silver/Quarantine, `zstd` untuk Gold) + **Delta Lake** (aktif penuh dengan ACID `UPDATE`, `DESCRIBE HISTORY`, dan `versionAsOf=0`)
- **Machine Learning:** `pyspark.ml` (`Pipeline`, `StringIndexer`, `VectorAssembler`, `LinearRegression`, `RandomForestRegressor`, `GBTRegressor`, `RegressionEvaluator`)
- **Visualisasi:** `matplotlib` + `seaborn` (**16 grafik PNG resolusi 150 dpi**, dihasilkan murni dari agregasi/sampel terkendali)

---

## Cara Menjalankan di Google Colab (Gratis — ≈12 GB RAM, 2 vCPU)

1. Buka [Google Colab](https://colab.research.google.com/) dan unggah notebook `notebooks/BigData_NYC_Taxi_Demand.ipynb`.
2. Di **Cell 1.2**, konfigurasi utama terpusat pada `SEED = 42`, `MONTHS = ["2024-01", ..., "2024-06"]`, `USE_DELTA = True`, `USE_WEATHER = True`, dan `USE_DRIVE`.
   - `USE_DRIVE = True` (dipakai pada eksekusi final): **strategi penyimpanan hibrida**. Bronze mentah dan `reports/` disimpan di Google Drive (`MyDrive/Analisis Big Data`), sedangkan seluruh keluaran Spark (Silver, Quarantine, Gold, Benchmark, Model) ditulis ke disk lokal Colab `/content/bigdata_work`, lalu `gold/` dan `models/` disalin kembali ke Drive di cell terakhir. Ini dilakukan karena *mount* FUSE Google Drive pernah memotong berkas partisi Silver menjadi 0 byte.
   - `USE_DRIVE = False`: semua berkas disimpan di `/content/bigdata_project` (hilang saat sesi Colab berakhir).
3. Klik **Runtime → Restart session and run all**.
4. Seluruh pipeline selesai dieksekusi dalam **20,50 menit** (target ≤ 45 menit) dan otomatis mengemas seluruh artefak laporan ke `reports_output.zip` (2,28 MB).

---

## Struktur Folder Proyek
```text
bigdata_project/
├── data/
│   ├── bronze/{trips, zone_lookup, weather}/        # Data mentah immutable (Parquet, CSV, JSON)
│   ├── silver/trips/                                # 19,21 juta baris tervalidasi, Parquet Snappy, year/month
│   ├── quarantine/trips/                            # 1,12 juta baris DLQ + error_type + raw_data_json
│   ├── gold/{demand_hourly, demand_hourly_delta, features, predictions}/  # Tabel analitik, Delta, & ML
│   └── benchmark/{csv_copy, parquet_snappy, parquet_zstd}/  # Benchmark 1 bulan (Maret 2024)
├── models/
│   └── best_demand_model/                           # PipelineModel terbaik (RandomForestRegressor)
├── notebooks/
│   └── BigData_NYC_Taxi_Demand.ipynb                # Notebook utama end-to-end beserta seluruh output eksekusi
├── reports/
│   ├── figures/                                     # 16 grafik PNG (150 dpi): 01_*.png s.d. 16_*.png
│   ├── metrics.json                                 # Seluruh metrik terukur (DQ, benchmark, EDA, ML, Delta)
│   ├── ingestion_log.csv                            # Log ingestion 8 berkas + checksum MD5
│   ├── data_quality_report.csv                      # Laporan pelanggaran 7 aturan Data Contract per bulan
│   └── phase_timings.csv                            # Log durasi eksekusi Fase 1 → Fase 8
├── Laporan_Proyek_Akhir.md                          # Laporan akhir lengkap (BAB I–V, Daftar Pustaka, Lampiran)
├── outline_presentasi.md                            # Outline 15 slide (2 presenter) + 10 prediksi pertanyaan dosen
├── projectkeseluruhanmaskdunya.md                   # Penjelasan santai seluruh proyek (catatan belajar)
└── README.md
```

> **Catatan:** dengan `USE_DRIVE = True`, folder `silver/`, `quarantine/`, dan `benchmark/` hanya ada di disk lokal Colab (`/content/bigdata_work/data/`) selama sesi berjalan. Yang tersimpan permanen di Google Drive adalah `bronze/`, `gold/`, `models/`, dan `reports/`.

---

## Ringkasan Hasil Nyata (Hasil Eksekusi Colab — `reports/metrics.json`)

| Komponen / Metrik | Hasil Terukur | Sumber Output |
|---|---|---|
| Total baris Bronze (Jan–Jun 2024) | **20.332.093 baris** (326,10 MB Parquet) | `reports/ingestion_log.csv` |
| Total baris Silver (valid) | **19.213.874 baris** (**94,50%**, 627,80 MB Snappy) | `reports/metrics.json` |
| Total baris Quarantine / DLQ | **1.118.219 baris** (**5,50%**, 110,96 MB Snappy) | `reports/data_quality_report.csv` |
| Rekonsiliasi `Bronze - (Silver + DLQ)` | **0 baris** *(Balance 100%, `assert row_diff == 0`)* | Fase 4 / `metrics.json` |
| Soft-flag `passenger_count = NULL` (dipertahankan) | **1.783.886 baris** (8,77% dari Bronze) | `reports/data_quality_report.csv` |
| Ukuran 1 bulan (`2024-03`, 3,36 juta baris) | CSV **666,56 MB** vs Snappy **98,74 MB (6,75×)** vs Zstd **73,85 MB (9,03×)** | `reports/metrics.json` |
| Median waktu `GROUP BY pu_zone` (3× run) | CSV **9,6047 dtk** vs Parquet-Snappy **0,6825 dtk (14,07× lebih cepat)** vs Zstd **0,6378 dtk (15,06×)** | `reports/metrics.json` |
| *Column Projection* Parquet (2 vs 32 kolom) | **0,509 dtk** vs **3,963 dtk** (**7,78× lebih cepat**) | `reports/metrics.json` |
| *Partition Pruning* (1 bulan vs 6 bulan) | **0,649 dtk** vs **1,844 dtk** (**2,84× lebih cepat**) | `reports/metrics.json` |
| Data Skew (`PULocationID`, 258 zona aktif) | Max `Midtown Center` 915.176 vs median 1.951,5 (**rasio 469,0×**) | `reports/metrics.json` |
| Gold `demand_hourly` (Top 50 zona × 4.368 jam) | **218.400 baris** (2,94 MB Parquet-Zstd, 2,32% jam nol, mencakup 95,93% trip Silver) | `reports/metrics.json` |
| **Model MLlib Terbaik (Test Set Juni 2024)** | **`RandomForestRegressor` (60 trees, depth 10)** | `reports/metrics.json` |
| **Metrik Model Terbaik (RMSE / MAE / $R^2$ / WAPE)** | **22,20** / **13,31** / **0,9426** / **15,01%** | `reports/metrics.json` |
| Pembanding `GBTRegressor` (Best) | RMSE **23,40** / MAE **14,08** / $R^2$ **0,9362** / WAPE **15,89%** | `reports/metrics.json` |
| Pembanding `LinearRegression` (Best) | RMSE **23,41** / MAE **14,43** / $R^2$ **0,9361** / WAPE **16,28%** | `reports/metrics.json` |
| Baseline Seasonal Naive (`lag_168h`) | RMSE **32,67** / WAPE **21,12%** *(RF menurunkan RMSE **32,06%**)* | `reports/metrics.json` |
| Baseline Naive (`lag_1h`) | RMSE **34,17** / WAPE **24,02%** | `reports/metrics.json` |
| Demo Delta Lake ACID & Time Travel | **Berhasil** (v0=`14` → v1=`19` trip; 3,15 MB → 3,66 MB; `versionAsOf=0` utuh) | `reports/metrics.json` |
| **Total Waktu Eksekusi Notebook di Colab** | **20,50 menit** (1.230,27 detik — target ≤ 45 menit ✅) | `reports/phase_timings.csv` |
