# LAPORAN PROYEK AKHIR
## NYC Taxi Demand Forecasting: Pipeline Big Data Medallion + Predictive Analytics dengan PySpark

---

<div align="center">

**Disusun untuk Memenuhi Tugas Proyek Akhir / Ujian Akhir Semester (UAS)**
**Mata Kuliah: Analisis Big Data**

<br>

**Disusun Oleh:**
1. Agus Susanto — NIM: 202310370311373
2. Boby Yohansyah — NIM: 202310370311374

<br>

**PROGRAM STUDI INFORMATIKA**
**FAKULTAS TEKNIK**
**UNIVERSITAS MUHAMMADIYAH MALANG**
**2026**

</div>

---

# BAB I — PENDAHULUAN

## 1.1 Latar Belakang
Layanan transportasi kota besar — baik taksi konvensional maupun transportasi daring — menghadapi tantangan operasional klasik berupa ketidakseimbangan antara pasokan armada dan permintaan penumpang pada ruang dan waktu yang berbeda. Ketika armada menumpuk di zona yang sepi, perusahaan kehilangan potensi pendapatan dan membakar bahan bakar secara sia-sia; sebaliknya, ketika permintaan melonjak tiba-tiba di kawasan perkantoran atau bandara pada jam sibuk, penumpang mengalami waktu tunggu panjang dan beralih ke kompetitor. Oleh karena itu, kemampuan meramalkan **jumlah permintaan perjalanan (*pickup*) di setiap zona untuk jam berikutnya** menjadi aset strategis yang bernilai tinggi (*Predictive Analytics*).

Data perjalanan taksi kota metropolitan seperti New York City (dipublikasikan resmi oleh *New York City Taxi & Limousine Commission / NYC TLC*) mencapai lebih dari **20,33 juta baris hanya dalam 6 bulan (Januari–Juni 2024)**. Pada skala ini, perangkat analisis desktop konvensional seperti Excel atau pemrosesan *single-machine* berbasis Pandas cepat menemui plafon perangkat keras (*hardware limit*), baik dari sisi keterbatasan RAM, lambatnya pembacaan berkas teks (*CSV*), maupun rapuhnya pembersihan data ketika dihadapkan pada data dunia nyata yang kotor (jarak nol, tarif negatif, tanggal lintas bulan, zona tak dikenal, dan rekaman duplikat).

Untuk menjawab tantangan tersebut, proyek ini merancang dan mengimplementasikan **simulasi pipeline Big Data end-to-end** berstandar industri yang memadukan arsitektur penyimpanan **Lakehouse Medallion** (*Bronze → Silver + Dead Letter Queue → Gold*) dengan mesin komputasi terdistribusi **Apache Spark (`PySpark 3.5.10` + `Spark MLlib`)** serta **Delta Lake**, dan seluruhnya berhasil dieksekusi secara *reproducible* di **Google Colab gratis** (≈12 GB RAM, 2 vCPU) dalam waktu **20,50 menit**.

## 1.2 Rumusan Masalah
Berdasarkan latar belakang tersebut, rumusan masalah pada proyek ini adalah:
1. **(Utama — Prediktif)** Bagaimana merancang pipeline *feature engineering* bebas *data leakage* dan model *machine learning* terdistribusi (*Spark MLlib*) untuk memprediksi jumlah permintaan perjalanan (*pickup*) Yellow Taxi di setiap zona NYC pada **jam berikutnya ($t$)**, serta apakah model tersebut mampu mengungguli *baseline* naif (`lag_1h` dan *seasonal naive* `lag_168h`)?
2. **(Pendukung — EDA Deskriptif)** Bagaimana karakteristik pola permintaan taksi NYC secara temporal (harian, per jam, *weekday* vs *weekend*), spasial (zona dan borough terpadat), operasional (jarak, durasi, tarif), serta hubungannya dengan kondisi cuaca?
3. **(Pendukung — Rekayasa Big Data)** Seberapa besar keuntungan penyimpanan kolumnar **Apache Parquet** (kompresi *Snappy* & *Zstd*) disertai partisi komposit `year/month` dibandingkan format baris **CSV** dari sisi ukuran disk, waktu eksekusi *query*, *column projection*, dan *partition pruning*, serta bagaimana tata kelola kualitas data (*Data Contract* + *Dead Letter Queue*) dan *time travel* (Delta Lake) diterapkan?

## 1.3 Tujuan Proyek
1. Membangun pipeline Big Data *end-to-end* berbasis arsitektur **Medallion** (*Bronze*, *Silver*, *Quarantine/DLQ*, *Gold*) yang reproducible, modular, dan hemat memori pada PySpark.
2. Membuktikan secara kuantitatif efisiensi format kolumnar Parquet, *partition pruning*, *predicate pushdown*, *broadcast join*, serta analisis *data skew* dan mitigasinya.
3. Mengembangkan dan mengevaluasi model prediktif permintaan taksi per zona per jam menggunakan **Spark MLlib** (`LinearRegression`, `RandomForestRegressor`, `GBTRegressor`) dengan *time-based split* yang ketat.
4. Menerjemahkan hasil prediksi menjadi rekomendasi bisnis alokasi armada serta merumuskan tata kelola dan kebijakan retensi data.

## 1.4 Batasan Masalah
1. Data transaksi dibatasi pada layanan **NYC Yellow Taxi** periode **6 bulan (Januari–Juni 2024)** — belum mencakup *Green Taxi* maupun *For-Hire Vehicles (Uber/Lyft)*.
2. Pemodelan difokuskan pada **Top 50 zona pickup terpadat** agar target tidak didominasi nilai nol (*extreme sparsity*) sekaligus tetap mewakili mayoritas mutlak perjalanan Yellow Taxi NYC.
3. Simulasi komputasi dijalankan pada mode `local[*]` (2 vCPU) di Google Colab gratis sebagai replikasi arsitektur terdistribusi (*scale-out ready*).
4. Faktor eksternal mencakup kalender 14 hari libur resmi US/NY dan cuaca per jam NYC (Open-Meteo), namun belum menyertakan jadwal konser, acara olahraga, maupun jadwal kedatangan penerbangan *real-time*.

## 1.5 Manfaat Proyek
- **Akademis**: Mengintegrasikan seluruh konsep inti perkuliahan Analisis Big Data (Pertemuan 1–4) dalam satu studi kasus empiris yang seluruh angkanya berasal dari eksekusi nyata.
- **Praktis / Operasional**: Memberikan cetak biru sistem prediksi permintaan jangka pendek untuk optimasi distribusi armada taksi/transportasi daring.

---

# BAB II — LANDASAN TEORI

## 2.1 Karakteristik Big Data (Kerangka 5V & 7V)
Big Data didefinisikan oleh sekumpulan karakteristik yang melampaui kemampuan sistem analitik konvensional. Dalam materi Pertemuan 1, karakteristik tersebut dirumuskan dalam **5V** (dan diperluas menjadi **7V**):
- **Volume**: Besarnya jumlah data yang harus disimpan dan diproses. Pada proyek ini, 6 bulan transaksi Yellow Taxi NYC mencapai **20.332.093 baris** (326,10 MB Parquet terkompresi; setara ±4 GB apabila disimpan sebagai CSV mentah — terbukti 1 bulan saja mencapai 666,56 MB dalam format CSV).
- **Velocity**: Kecepatan data masuk ke sistem; disimulasikan sebagai *micro-batch* bulanan yang pada produksi masuk terus-menerus setiap detik.
- **Variety**: Keragaman format data — proyek ini memadukan tiga format berbeda secara nyata: biner kolumnar **Parquet** (trip), teks terstruktur **CSV** (zone lookup), dan semi-terstruktur **JSON** (Open-Meteo Weather REST API).
- **Veracity**: Tingkat kebenaran dan kebersihan data. Audit kualitas membuktikan **5,50%** (1.118.219 baris) data mentah melanggar aturan bisnis dan **8,77%** (1.783.886 baris) memiliki `passenger_count = NULL`.
- **Value**: Kemampuan mengubah data menjadi keputusan operasional bernilai bisnis (prediksi permintaan dan alokasi armada).
- **Variability & Visualisation (7V)**: Variabilitas pola ekstrem antar jam, hari, hari libur, dan cuaca, serta penyajian jutaan baris menjadi 16 visualisasi informatif.

## 2.2 Sistem Terdistribusi, *Scale-Out*, *Data Locality*, & Anti *Over-Engineering*
Sistem konvensional mengandalkan **skalabilitas vertikal (*scale-up*)** yang dibatasi plafon perangkat keras (*hardware limit*), eskalasi biaya eksponensial, dan *single point of failure*. Sistem terdistribusi menerapkan **skalabilitas horizontal (*scale-out*)** di atas banyak mesin komoditas berdasarkan enam prinsip utama: *partitioning*, *replication*, *communication*, *coordination*, *fault tolerance*, dan *scalability*.

Kunci efisiensi pemrosesan Big Data adalah **Data Locality**: instruksi komputasi berukuran kecil dikirim ke *node* tempat partisi data tersimpan sehingga meminimalkan perpindahan data mentah melintasi jaringan. Di sisi lain, perancangan sistem wajib **menghindari *over-engineering*** (Pertemuan 1): komponen kompleks seperti Kafka atau Airflow tidak dipaksakan apabila karakteristik sumber data masih berupa *batch* historis bulanan.

## 2.3 Arsitektur Big Data: *Partitioning*, Lambda vs Kappa, & HDFS vs Cloud Storage
- **Skema Partisi Data (Pertemuan 2)**: Terdiri atas *Range*, *Hash*, *Key*, dan **Composite Partitioning** (gabungan multi-atribut seperti `year` dan `month`).
- **Arsitektur Lambda vs Kappa**: **Lambda Architecture** memisahkan *Batch Layer* (akurasi penuh pada data historis) dan *Speed Layer* (latensi rendah untuk data *real-time*) yang digabungkan di *Serving Layer*. **Kappa Architecture** menggunakan satu jalur *streaming* berbasis *event log* (mis. Apache Kafka) dengan kemampuan *replay* untuk pemrosesan historis. Proyek ini berperan sebagai **Batch Layer** dalam Arsitektur Lambda.
- **HDFS vs Cloud Object Storage**: HDFS menyimpan blok data terdistribusi *on-premise* (*NameNode/DataNode*, blok 128 MB, 3 replika), sedangkan Cloud Object Storage (S3, GCS, Azure Data Lake) memisahkan *compute* dan *storage* secara elastis (*pay-as-you-go*).

## 2.4 Pemrosesan Terdistribusi: MapReduce vs Apache Spark (DAG, *Lazy Evaluation*, Catalyst)
Generasi awal **Hadoop MapReduce** menulis setiap *intermediate state* ke disk di antara fase *Map* dan *Reduce* sehingga menimbulkan beban Disk I/O tinggi. **Apache Spark** (Zaharia et al., 2016) memproses data secara ***in-memory* berbasis Directed Acyclic Graph (DAG)**. Transformasi Spark DataFrame bersifat ***lazy evaluation*** dan dioptimalkan oleh **Catalyst Optimizer** (*predicate pushdown*, *column pruning*, *operator fusion*) sebelum dieksekusi oleh *action*.

Operasi lintas partisi memicu **Shuffle (`Exchange`)**. Dua mekanisme optimasi utama pada proyek ini adalah **Broadcast Join** (menyalin tabel referensi kecil ke tiap *executor* agar tidak terjadi *shuffle* tabel fakta besar) dan **mitigasi Data Skew** melalui **Adaptive Query Execution (AQE)** serta teknik **Salting** dua tahap.

## 2.5 Penyimpanan Kolumnar Apache Parquet & Partisi vs *Bucketing*
Format berbasis baris (*row-oriented*) seperti **CSV** memaksa mesin membaca seluruh kolom pada setiap baris teks meskipun *query* hanya memerlukan sebagian kecil kolom. Sebaliknya, **Apache Parquet** menyimpan data secara kolumnar dalam hierarki **Header → Row Groups → Column Chunks → Pages → File Footer** (berisi skema dan statistik *min/max*), menerapkan **Dictionary Encoding**, **Run-Length Encoding (RLE)**, dan **Bit Packing** diikuti kompresi **Snappy** (cepat) atau **Zstd** (lebih rapat). Struktur ini mengaktifkan **Column Projection** dan **Predicate Pushdown**.

Dalam pengorganisasian berkas (Pertemuan 4), **Partitioning** digunakan untuk kolom **kardinalitas rendah** (`year/month`) agar direktori yang tidak relevan dipangkas (*partition pruning*), sedangkan **Bucketing** (`Hash(kolom) mod N`) digunakan untuk kolom **kardinalitas tinggi** (`pu_location_id`) guna mempercepat *join* dan agregasi tanpa menimbulkan *small file problem*.

## 2.6 Arsitektur Lakehouse, Medallion, *Data Contract*, DLQ, Delta Lake, & Retensi
**Data Lakehouse** (Armbrust et al., 2021) menggabungkan efisiensi biaya *Data Lake* dengan keandalan transaksi **ACID** *Data Warehouse* melalui pola **Medallion**:
- **Bronze (Raw Zone)**: *Landing zone* ***immutable*** dengan metadata audit & *checksum* untuk *reprocessing / replay*.
- **Silver (Cleansed Zone)**: Data tervalidasi terhadap **Data Contract** (*Schema-on-Read → Schema-on-Write*), harmonisasi tipe & zona waktu (ISO-8601), dan pengayaan dimensi.
- **Quarantine / Dead Letter Queue (DLQ)**: Menampung baris yang melanggar *Data Contract* lengkap dengan `error_type`, waktu *ingestion*, dan `raw_data_json` untuk audit dan perbaikan.
- **Gold (Curated Zone)**: *Single source of truth* teragregasi siap konsumsi BI/EDA dan ML.

**Delta Lake** (Armbrust et al., 2020) menambahkan *transaction log* (`_delta_log`) di atas Parquet untuk mendukung **ACID** dan ***Time Travel*** (`DESCRIBE HISTORY`, `versionAsOf`). Karena setiap `UPDATE/DELETE` mempertahankan berkas lama (*copy-on-write*), pengelolaan retensi dan perintah **`VACUUM`** wajib diterapkan untuk mencegah pembengkakan biaya penyimpanan (*storage bloat*) dan degradasi pembacaan metadata.

## 2.7 Pemodelan Prediktif Deret Waktu & Metrik Evaluasi
Peramalan permintaan per zona per jam wajib menggunakan **Time-Based Split** kronologis dan fitur historis murni (`rowsBetween(-N, -1)`) guna mencegah ***temporal data leakage***. Tiga model regresi **Spark MLlib** (`LinearRegression`, `RandomForestRegressor`, dan `GBTRegressor` — Friedman, 2001) dibandingkan terhadap dua *baseline* naif (`lag_1h` dan *seasonal naive* `lag_168h`) menggunakan metrik:
$$\text{RMSE} = \sqrt{\frac{1}{n}\sum_{i=1}^{n}(y_i - \hat{y}_i)^2}, \qquad \text{MAE} = \frac{1}{n}\sum_{i=1}^{n}|y_i - \hat{y}_i|, \qquad \text{WAPE} = \frac{\sum_{i=1}^{n}|y_i - \hat{y}_i|}{\sum_{i=1}^{n}|y_i|} \times 100\%$$
$$\text{sMAPE} = \frac{100\%}{n}\sum_{i=1}^{n}\frac{2|y_i - \hat{y}_i|}{|y_i| + |\hat{y}_i|}$$
Metrik **MAPE** klasik tidak digunakan karena grid waktu lengkap mengandung 5.057 baris jam sepi dengan $y_i = 0$ yang mengakibatkan pembagian dengan nol ($\infty$). **WAPE** stabil terhadap nilai nol dan mencerminkan persentase galat terhadap total volume permintaan aktual.

---

# BAB III — METODOLOGI

## 3.1 Sumber dan Karakteristik Dataset
1. **NYC TLC Yellow Taxi Trip Records (Jan–Jun 2024)**: 6 berkas bulanan Parquet resmi (`yellow_tripdata_2024-01.parquet` s.d. `2024-06.parquet`), total **20.332.093 baris** (326,10 MB).
2. **NYC Taxi Zone Lookup (`taxi_zone_lookup.csv`)**: 265 baris pemetaan `LocationID → Borough, Zone, service_zone` (0,012 MB).
3. **Open-Meteo Historical Weather API (`nyc_weather_hourly_2024.json`)**: **4.368 jam** data cuaca historis NYC (`40.7128, -74.0060`, zona waktu `America/New_York`, 0,193 MB) meliputi `temperature_2m`, `precipitation`, `rain`, `snowfall`, dan `windspeed_10m`.
4. **Kalender Hari Libur US/NY 2024**: **14 hari libur resmi** dari pustaka `holidays` (`US`, subdivisi `NY`).

## 3.2 Arsitektur Pipeline & Pemetaan Materi Kuliah
Pipeline dijalankan sebagai **Batch Layer** berpola **Medallion** di atas `PySpark 3.5.10` (`local[*]`, 2 vCPU, `spark.driver.memory=8g`, `shuffle.partitions=32`, AQE aktif, Delta Lake aktif, `SEED=42`):

```text
[Sumber Eksternal]         [BRONZE (Raw)]              [SILVER (Cleansed)]                 [GOLD (Curated)]               [SERVING]
NYC TLC Parquet   ──(F2)─> bronze/trips/year=/month=/ ─(F3-4)─> silver/trips/year=/month=/ ─(F6)─> gold/demand_hourly/  ──> 8 Grafik EDA
Zone Lookup CSV   ───────> bronze/zone_lookup/           │      (Parquet Snappy,                   (Parquet Zstd,            Spark MLlib (F7)
Open-Meteo JSON   ───────> bronze/weather/               │       Broadcast Join, snake_case)        Top 50 zona × jam)   ──> Rekomendasi Armada (F8)
                           + ingestion_log.csv           │                                  ─(F7)─> gold/features/       ──> Demo Delta Time Travel (F8)
                                                         └──(F3 invalid/dup)──> quarantine/trips/ (DLQ)
```

### Tabel 3.1 Pemetaan Konsep Materi Kuliah (Pertemuan 1 – Pertemuan 4)
| Materi | Konsep Kunci | Implementasi Nyata di Proyek |
|---|---|---|
| **P1 – Karakteristik & Ekosistem** | 5V/7V, *scale-out* vs *scale-up*, *data locality*, anti *over-engineering* | Analisis 7V pada 20,33 juta baris; PySpark sebagai *scale-out engine*; justifikasi memilih *Batch Medallion* tanpa memaksakan Kafka/Airflow |
| **P2 – Arsitektur Big Data** | *Partitioning* (range/hash/key/composite), *fault tolerance* & *retry*, Lambda vs Kappa, HDFS vs Cloud Storage | Partisi komposit `year/month`; *hash partitioning* pada agregasi/salting; *retry* 3× pada *ingestion*; posisi *Batch Layer* Lambda; perbandingan storage Drive vs Cloud S3/GCS |
| **P3 – Pemrosesan Terdistribusi** | MapReduce vs DAG *in-memory*, *lazy evaluation*, Catalyst, *row* vs *columnar*, *batch ingestion*, *Extract-Validate-Transform* (kasus kantin), *data skew & shuffle* | Spark DataFrame + Catalyst; `explain("formatted")` DAG/stage/shuffle; benchmark CSV vs Parquet (*column projection & predicate pushdown*); analisis *skew* 469,0× + demo *salting* & AQE |
| **P4 – Penyimpanan Terdistribusi** | Medallion (Bronze/Silver/Gold), *Data Contract*, *Schema-on-Read* vs *Schema-on-Write*, DLQ/*Quarantine*, internal Parquet (Footer/Dictionary/RLE/Snappy/Zstd), partisi vs *bucketing*, ACID/*Time Travel*, retensi | Struktur Medallion lengkap; *Data Contract* tertulis; DLQ multi-error; perbandingan Snappy vs Zstd (hemat 9,03×); baca jumlah baris dari Parquet Footer; demo **Delta Lake Time Travel** (`DESCRIBE HISTORY`, `versionAsOf=0`) + diskusi `VACUUM`; tabel retensi |

## 3.3 Data Contract & Aturan Validasi (Fase 3)
Fungsi modular `validate_trips()` mengevaluasi 7 aturan simultan per baris (seluruh pelanggaran dicatat dalam `error_type` dipisahkan `|`):
1. `out_of_month_range`: `tpep_pickup_datetime` tidak null dan tahun-bulannya sesuai bulan berkas sumber.
2. `invalid_duration`: `tpep_dropoff_datetime > tpep_pickup_datetime` dan durasi antara **1 menit s.d. 240 menit (4 jam)**.
3. `invalid_trip_distance`: `0 < trip_distance <= 100` mil.
4. `invalid_fare_or_total`: `0 < fare_amount <= 500` USD dan `total_amount >= fare_amount - 0.01`.
5. `invalid_passenger_count`: Jika tidak null, wajib bilangan bulat **1–6**. Baris dengan `passenger_count = NULL` **tidak dibuang** ke DLQ, melainkan ditandai dengan `passenger_count_is_null = True` agar tidak menyebabkan *underestimation* pada target volume permintaan (`trip_count`).
6. `invalid_location_id`: `PULocationID` dan `DOLocationID` terdaftar pada `taxi_zone_lookup.csv` serta bukan zona *Unknown/N/A* (264, 265).
7. `duplicate_record`: Duplikat persis pada 6 kolom kunci `(tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID, fare_amount, trip_distance)` dideteksi dengan `Window.row_number()` deterministik dan dialirkan ke DLQ sehingga persamaan **`Bronze = Silver + Quarantine`** seimbang 100%.

## 3.4 Alur Tiap Fase & Skenario Pemodelan
- **Fase 1–2 (Setup & Bronze)**: Instalasi OpenJDK 17, `PySpark 3.5.10`, `delta-spark`; unduh 6 bulan Parquet + CSV lookup + JSON cuaca dengan *retry* 3×; catat `ingestion_log.csv` + MD5; pembacaan lintas bulan menyamakan kapitalisasi kolom (`Airport_fee` vs `airport_fee`) di memori tanpa menyentuh berkas mentah.
- **Strategi Penyimpanan Hibrida**: Bronze mentah, folder `reports/`, serta salinan akhir `gold/` dan `models/` disimpan permanen di Google Drive, sedangkan seluruh keluaran Spark (Silver, Quarantine, Gold, Benchmark, Model) ditulis ke disk lokal VM Colab (`/content/bigdata_work`). Keputusan ini diambil karena pada eksekusi sebelumnya *mount* FUSE Google Drive memotong 4 berkas partisi Silver menjadi 0 byte setelah ditulis Spark. Di akhir notebook, `gold/` dan `models/` disalin kembali ke Drive disertai verifikasi ukuran berkas.
- **Fase 3–4 (DLQ & Silver)**: Pisahkan valid vs Quarantine; lakukan *casting* presisi, penamaan `snake_case`, 8 kolom turunan, dokumentasi waktu lokal `America/New_York` (ISO-8601), dan **Broadcast Join** ke tabel lookup zona. Tulis Silver berformat Parquet-Snappy berpartisi `year/month`.
- **Fase 5 (Benchmark & Skew)**: Bandingkan Maret 2024 identik (3.360.012 baris, 4 file/format) pada CSV, Parquet-Snappy, dan Parquet-Zstd (ukuran disk, median 3× query `GROUP BY` dengan `clearCache()`, *column projection* 2 vs 32 kolom, *partition pruning* & *predicate pushdown* via `explain()` (*query* dibangun ulang pada setiap pengulangan agar Spark tidak memakai ulang hasil *shuffle* sebelumnya), serta analisis *skew* + demo *salting* 2-tahap).
- **Fase 6 (Gold & EDA)**: Agregasi **Top 50 zona × 4.368 jam lengkap** (`trip_count = 0` untuk jam tanpa trip), gabung cuaca Open-Meteo, simpan Parquet-Zstd partisi `year/month`, dan hasilkan **8 grafik EDA bernarasi**.
- **Fase 7–8 (MLlib, Insight Armada, Delta Lake & Retensi)**:
  - **25 Fitur** (24 fitur numerik + `pu_borough_idx`): Kalender & libur US/NY (`hour`, `day_of_week`, `is_weekend`, `day_of_month`, `is_holiday`, `hour_sin/cos`, `dow_sin/cos`), *Lag* (`lag_1h`, `lag_2h`, `lag_3h`, `lag_24h`, `lag_168h`), *Rolling* masa lalu (`rolling_mean_3h`, `rolling_mean_24h`, `rolling_std_24h` via `rowsBetween(-N, -1)`), Cuaca (`temp_c`, `precipitation_mm`, `windspeed_kmh`, `is_raining`), *Target Encoding* khusus Train (`zone_mean_train`, `zone_hour_mean_train`, `zone_dow_mean_train`), serta `pu_borough_idx`.
  - **Kolom `month` sengaja tidak dijadikan fitur**: data Train hanya berisi bulan 1–4, sedangkan Validation (bulan 5) dan Test (bulan 6) memiliki nilai `month` yang tidak pernah dilihat model saat *training*. Model berbasis pohon akan memperlakukan bulan 5–6 sama dengan bulan 4, sedangkan regresi linear melakukan ekstrapolasi yang tidak dapat dipertanggungjawabkan. Kolom `month` tetap dipakai untuk *time-based split* dan partisi penyimpanan.
  - **Split Kronologis**: Train = Jan–Apr 2024 (**136.800 baris**, setelah membuang 168 jam awal *warm-up* lag), Validation = Mei 2024 (**37.200 baris**), Test = Juni 2024 (**36.000 baris**).
  - **Tuning Ringan**: 2 Baseline (*Naive* `lag_1h`, *Seasonal Naive* `lag_168h`) vs `LinearRegression` (2 `regParam`), `RandomForestRegressor` (2 kombinasi `numTrees × maxDepth`), dan `GBTRegressor` (4 kombinasi `maxDepth × stepSize`, `maxIter=40`). Model terbaik dipilih berdasarkan **Validation RMSE**, lalu diuji final pada Test Set.

---

# BAB IV — HASIL DAN PEMBAHASAN

Seluruh angka pada bab ini berasal langsung dari eksekusi nyata notebook `notebooks/BigData_NYC_Taxi_Demand.ipynb` di Google Colab (`reports/metrics.json`, `reports/ingestion_log.csv`, `reports/data_quality_report.csv`, `reports/phase_timings.csv`, dan 16 grafik PNG di `reports/figures/`).

## 4.1 Hasil Ingestion & Zona Bronze (Fase 2)
Seluruh 8 berkas sumber (6 file bulanan Yellow Taxi Parquet, 1 file CSV lookup zona, dan 1 file JSON cuaca Open-Meteo) berhasil di-*ingest* dengan status `SUCCESS` dalam **38,27 detik (0,64 menit)** tanpa satu pun kegagalan. Durasi yang singkat ini karena 6 berkas trip dan JSON cuaca sudah tersimpan di Bronze Google Drive dari unduhan sebelumnya (log notebook: `cached_local`), sehingga notebook cukup menghitung ulang jumlah baris dan *checksum* MD5-nya.

**Tabel 4.1 Ringkasan Ingestion Log Zona Bronze (`reports/ingestion_log.csv`)**

| Nama Berkas | Sumber | Format | Ukuran (MB) | Jumlah Baris | Checksum MD5 (10 char) | Status |
|---|---|---|---:|---:|---|---|
| `yellow_tripdata_2024-01.parquet` | `nyc_tlc` | PARQUET | 47,65 | 2.964.624 | `10dff36f5a` | SUCCESS |
| `yellow_tripdata_2024-02.parquet` | `nyc_tlc` | PARQUET | 48,02 | 3.007.526 | `997cd7f3d1` | SUCCESS |
| `yellow_tripdata_2024-03.parquet` | `nyc_tlc` | PARQUET | 57,30 | 3.582.628 | `3feb561054` | SUCCESS |
| `yellow_tripdata_2024-04.parquet` | `nyc_tlc` | PARQUET | 56,39 | 3.514.289 | `baf49cbdc0` | SUCCESS |
| `yellow_tripdata_2024-05.parquet` | `nyc_tlc` | PARQUET | 59,66 | 3.723.833 | `4c7ae7c5bc` | SUCCESS |
| `yellow_tripdata_2024-06.parquet` | `nyc_tlc` | PARQUET | 57,09 | 3.539.193 | `2718582945` | SUCCESS |
| `taxi_zone_lookup.csv` | `nyc_tlc` | CSV | 0,012 | 265 | `c6064b7c14` | SUCCESS |
| `nyc_weather_hourly_2024.json` | `open_meteo_api` | JSON | 0,193 | 4.368 | `2e67f6710b` | SUCCESS |
| **Total Trip Bronze (6 Bulan)** | — | **PARQUET** | **326,10** | **20.332.093** | — | **100% OK** |

## 4.2 Hasil Validasi Data Contract & Data Quality Report (Fase 3)
Dari **20.332.093 baris** Bronze yang divalidasi terhadap 7 aturan *Data Contract*, sebanyak **19.213.874 baris (94,50%)** lolos ke Silver dan **1.118.219 baris (5,50%)** masuk ke **Quarantine / DLQ** (ukuran disk 110,96 MB). Sebanyak **1.783.886 baris valid (8,77%)** memiliki `passenger_count = NULL` (meningkat tajam dari 3,86% di Januari menjadi ~10–11% sejak Maret–Juni 2024) dan berhasil dipertahankan ke Silver menggunakan *soft-flag* sehingga tidak menghilangkan hampir 9% volume perjalanan nyata.

**Tabel 4.2 Ringkasan Pelanggaran Data Contract per Jenis Error (Jan–Jun 2024, `reports/data_quality_report.csv`)**

| Jenis Pelanggaran (`error_type`) | Jumlah Baris Melanggar | Persentase dari Bronze (%) | Penanganan |
|---|---:|---:|---|
| `invalid_trip_distance` | 365.047 | 1,795% | Quarantine (DLQ) |
| `invalid_fare_or_total` | 324.332 | 1,595% | Quarantine (DLQ) |
| `invalid_duration` | 247.548 | 1,218% | Quarantine (DLQ) |
| `invalid_passenger_count` | 221.273 | 1,088% | Quarantine (DLQ) |
| `invalid_location_id` | 208.872 | 1,027% | Quarantine (DLQ) |
| `duplicate_record` | 914 | 0,004% | Quarantine (DLQ) |
| `out_of_month_range` | 149 | 0,001% | Quarantine (DLQ) |
| `soft_flag_passenger_count_null` | 1.783.886 | 8,774% | Dipertahankan ke Silver dgn flag |

*(Catatan: Jumlah akumulasi pelanggaran lintas 7 aturan = 1.368.135 lebih besar daripada 1.118.219 baris karantina karena sebagian baris melanggar lebih dari satu aturan secara bersamaan, dan seluruh jenis pelanggarannya dicatat lengkap pada kolom `error_type`.)*

**Tabel 4.3 Proporsi Data Valid vs Karantina per Bulan**

| Bulan | Total Baris Bronze | Baris Valid (Silver) | % Valid | Baris Karantina (DLQ) | % DLQ |
|---|---:|---:|---:|---:|---:|
| 2024-01 | 2.964.624 | 2.802.025 | 94,52% | 162.599 | 5,48% |
| 2024-02 | 3.007.526 | 2.834.736 | 94,25% | 172.790 | 5,75% |
| 2024-03 | 3.582.628 | 3.360.012 | 93,79% | 222.616 | 6,21% |
| 2024-04 | 3.514.289 | 3.334.678 | 94,89% | 179.611 | 5,11% |
| 2024-05 | 3.723.833 | 3.533.276 | 94,88% | 190.557 | 5,12% |
| 2024-06 | 3.539.193 | 3.349.147 | 94,63% | 190.046 | 5,37% |
| **Total** | **20.332.093** | **19.213.874** | **94,50%** | **1.118.219** | **5,50%** |

*Gambar 4.1: Proporsi Data Valid vs Karantina (DLQ) dan Sebaran Error — lihat `reports/figures/01_data_quality_report.png`.*

## 4.3 Hasil Transformasi Silver & Rekonsiliasi Baris (Fase 4)
Transformasi Silver memverifikasi dua operasi **`BroadcastHashJoin`** (untuk *pickup* dan *dropoff* lookup) pada `explain("simple")` tanpa *shuffle* tabel fakta, lalu menulis 6 partisi fisik (`year=2024/month=1` s.d. `month=6`, berkisar 92,67–114,56 MB per bulan).

**Tabel 4.4 Rekonsiliasi Jumlah Baris Lintas Lapisan Medallion**

| Lapisan | Jumlah Baris | Persentase dari Bronze | Ukuran Disk (MB) | Format & Partisi |
|---|---:|---:|---:|---|
| **Bronze (Raw)** | 20.332.093 | 100,00% | 326,10 | Parquet mentah (immutable) |
| **Silver (Cleansed)** | 19.213.874 | 94,50% | 627,80 | Parquet + Snappy, `year/month` |
| **Quarantine (DLQ)** | 1.118.219 | 5,50% | 110,96 | Parquet + Snappy, `year/month` |
| **Selisih (`Bronze - Silver - DLQ`)** | **0 baris** | **0,00%** | — | **Balance 100% (`assert row_diff == 0`)** |

*(Ukuran Silver lebih besar dari Bronze karena pengayaan 12 kolom baru: nama borough & zona pickup/dropoff bertipe string serta 8 kolom turunan waktu, durasi, kecepatan, dan flag.)*

## 4.4 Hasil Benchmark Teknis (CSV vs Parquet), Explain Plan, & Data Skew (Fase 5)
Pengujian dilakukan secara adil pada 1 bulan Silver identik (**Maret 2024**, **3.360.012 baris**, 32 kolom, 4 berkas partisi per format) dengan `spark.catalog.clearCache()` sebelum setiap eksekusi dan mengambil median dari 3× pengulangan:

**Tabel 4.5 Perbandingan Ukuran Disk, Waktu Query, Column Projection, & Partition Pruning (`reports/metrics.json`)**

| Skenario Pengujian | CSV (Row-Oriented) | Parquet (Snappy) | Parquet (Zstd) | Efisiensi / Speedup |
|---|---:|---:|---:|---|
| Ukuran Disk 1 Bulan (MB) | 666,56 | 98,74 | **73,85** | **6,75×** (Snappy), **9,03×** (Zstd) |
| Median Waktu `GROUP BY pu_zone` (dtk, 3×) | 9,6047 | 0,6825 | **0,6378** | **14,07×** (Snappy), **15,06×** (Zstd) |
| Column Projection: Baca 2 Kolom (dtk) | 9,611 | **0,509** | — | Parquet **18,88×** lebih cepat dari CSV |
| Column Projection: Baca Semua 32 Kolom (dtk) | 32,508 | 3,963 | — | Hemat **7,78×** di Parquet (2 vs 32 kolom) |
| Partition Pruning: 1 Bulan vs 6 Bulan (dtk) | — | **0,649** vs 1,844 | — | **2,84×** lebih cepat dengan *pruning* |

*(Catatan: pada eksekusi ini Parquet-Zstd sedikit lebih cepat daripada Snappy pada query agregasi (0,6378 vs 0,6825 dtk). Selisihnya kecil, sehingga keunggulan utama Zstd tetap pada ukuran disk yang lebih rapat. Pengukuran *partition pruning* membangun ulang *query* pada setiap pengulangan agar Spark tidak memakai ulang hasil *shuffle* dari pengulangan sebelumnya.)*

Bukti `explain("formatted")` pada *query* `WHERE year = 2024 AND month = 3 AND fare_amount > 50` menampilkan langsung:
- `PartitionFilters: [isnotnull(year), isnotnull(month), (year = 2024), (month = 3)]` (5 bulan lain tidak disentuh),
- `PushedFilters: [IsNotNull(fare_amount), GreaterThan(fare_amount, 50.0)]`, dan
- `ReadSchema: struct<fare_amount:double>` (hanya 1 kolom dibaca dari 32 kolom).

Sementara itu, `explain("formatted")` pada `GROUP BY pu_zone` membuktikan pola eksekusi DAG: `Scan parquet` → `HashAggregate` (parsial lokal) → **`Exchange hashpartitioning(pu_zone, 32)` (Shuffle antar-stage)** → `HashAggregate` (final) di bawah `AdaptiveSparkPlan` (AQE).

**Analisis Data Skew:** Dari **258 zona aktif**, zona terpadat **`Midtown Center`** mencatat **915.176 trip**, sedangkan median seluruh zona hanya **1.951,5 trip** (rata-rata 74.472,4; P90 308.949,6) — menghasilkan **rasio skew 469,0×**. Top 10 zona menyumbang **37,71%** total trip NYC. Demonstrasi mitigasi **Salting 2-Tahap (`NUM_SALTS=8`)** pada Maret 2024 membuktikan akurasi identik 100% (`selisih count = 0`) terhadap agregasi standar (waktu lokal 1,401 dtk untuk versi *salted* vs 0,747 dtk untuk agregasi standar karena *overhead* 1 *shuffle* tambahan pada `local[*]`, namun pada klaster multi-node *salting* + Spark AQE memecah beban *straggler* pada zona panas).

*Gambar 4.2 & 4.3: Perbandingan Benchmark CSV vs Parquet (`02_benchmark_csv_vs_parquet.png`) dan Analisis Data Skew & Kurva Konsentrasi (`03_data_skew_analysis.png`).*

## 4.5 Hasil Gold Layer & Analisis Eksploratif Deskriptif — 8 Grafik EDA (Fase 6)
Tabel `gold/demand_hourly` berisi tepat **218.400 baris** (**Top 50 zona × 4.368 jam** periode 1 Jan–30 Jun 2024) dengan **5.057 baris (2,32%)** bernilai `trip_count = 0` dan ukuran disk hanya **2,94 MB** (Parquet-Zstd berpartisi `year/month`). Top 50 zona mencakup **18.432.444 dari 19.213.874 trip Silver (95,93%)**, sama persis dengan pangsa Top 50 pada analisis *skew* Fase 5 karena keduanya dihitung dari seluruh baris Silver yang dijamin terbaca lengkap melalui `assert` di notebook.

Ringkasan 8 grafik EDA (`reports/figures/04_*.png` s.d. `11_*.png`):
1. **Tren Harian (`04_eda_daily_trips.png`)**: Rata-rata **105.571 trip/hari**; puncak tertinggi pada **Kamis, 16 Mei 2024 (136.873 trip)** dan terendah pada **Minggu, 7 Januari 2024 (63.567 trip)** di musim dingin.
2. **Heatmap Jam × Hari (`05_eda_heatmap_hour_dow.png`)**: Puncak permintaan terjadi pada **Kamis pukul 18:00 (rata-rata 9.134 trip/jam)**, sedangkan titik tersepi pada **Selasa pukul 03:00 (168 trip/jam)**.
3. **Top 15 Zona Pickup (`06_eda_top15_zones.png`)**: Tiga zona terpadat adalah **Midtown Center (915.176 trip)**, **Upper East Side South (911.807 trip)**, dan **Upper East Side North (846.718 trip)**, disusul **JFK Airport** (816,3 ribu trip) di peringkat keempat.
4. **Distribusi per Borough (`07_eda_borough_distribution.png`)**: **Manhattan mendominasi 89,94% (17,28 juta trip)**, diikuti **Queens 8,58% (1,65 juta trip — efek bandara JFK & LaGuardia)**, Brooklyn 1,21% (0,23 juta), Bronx 0,27% (0,05 juta), serta Staten Island & EWR (< 0,01%).
5. **Weekday vs Weekend (`08_eda_weekday_vs_weekend.png`)**: *Weekday* melonjak tajam sejak pukul 07:00 dan memuncak pada pukul **18:00 (8.028 trip/jam)** mengikuti ritme komuter, sedangkan *weekend* memiliki permintaan dini hari (00:00–02:00) jauh lebih tinggi dan memuncak pukul **18:00 (6.474 trip/jam)**.
6. **Distribusi Jarak & Durasi (`09_eda_distance_duration_dist.png`)**: Sangat *right-skewed* — median jarak hanya **1,80 mil** (P25 1,08; P75 3,31; P95 **12,56 mil**) dan median durasi **12,63 menit** (P25 7,80; P75 20,23; P95 **41,30 menit**), mengindikasikan dominasi perjalanan jarak pendek dalam Manhattan dan ekor kanan rute bandara.
7. **Rata-rata Tarif per Jam (`10_eda_avg_fare_by_hour.png`)**: Tarif rata-rata tertinggi terjadi pada **pukul 05:00 (USD 26,39**, jarak rata-rata 5,99 mil) karena proporsi trip bandara tinggi di jam subuh, sedangkan terendah pada **pukul 02:00 (USD 16,18)**.
8. **Permintaan vs Cuaca NYC (`11_eda_weather_vs_demand.png`)**: Suhu berkorelasi positif lemah terhadap permintaan (**$r = 0{,}294$** — rata-rata permintaan Top 50 zona naik dari 2,85 ribu trip/jam pada suhu $<0^\circ\text{C}$ menjadi 6,08 ribu pada $>30^\circ\text{C}$). Curah hujan hanya berkorelasi sangat lemah (**$r = 0{,}051$**); rata-rata pada kategori hujan lebat ($>5\text{ mm/jam}$) tercatat **5,21 ribu trip/jam** dibandingkan kondisi cerah (**4,16 ribu trip/jam**). Temuan ini bersifat **korelasi, bukan bukti sebab-akibat**: kategori hujan lebat hanya berisi 27 jam dan suhu $>30^\circ\text{C}$ hanya 63 jam, serta suhu hangat bertepatan dengan musim semi–awal panas ketika tren permintaan memang sedang naik (lihat EDA 1). Dugaan bahwa penumpang beralih dari berjalan kaki ke taksi saat hujan masih perlu diuji lebih lanjut.

## 4.6 Hasil Pemodelan Prediktif Spark MLlib vs Baseline (Fase 7)
Tabel `gold/features/` menyimpan **25 fitur** (24 fitur numerik + `pu_borough_idx`; 0 nilai null, ukuran 5,38 MB Parquet-Zstd) dengan pembagian kronologis Train = **136.800 baris** (Jan–Apr), Validation = **37.200 baris** (Mei), dan Test = **36.000 baris** (Juni).

**Tabel 4.6 Perbandingan Kinerja Seluruh Model MLlib vs Baseline pada Test Set — Juni 2024 (`reports/metrics.json`)**

| Model | Val RMSE (Mei) | Test RMSE (Jun) | Test MAE | Test $R^2$ | Test WAPE (%) | Test sMAPE (%) |
|---|---:|---:|---:|---:|---:|---:|
| **`RandomForestRegressor` (60 trees, depth 10) — TERBAIK** | **22,17** | **22,20** | **13,31** | **0,9426** | **15,01%** | **25,80%** |
| `GBTRegressor` (depth 7, step 0,08, iter 40) | 22,51 | 23,40 | 14,08 | 0,9362 | 15,89% | 28,93% |
| `LinearRegression` (`regParam=0.5`) | 23,76 | 23,41 | 14,43 | 0,9361 | 16,28% | 33,57% |
| Baseline 2: Seasonal Naive (`lag_168h`) | 32,40 | 32,67 | 18,72 | 0,8756 | 21,12% | 33,56% |
| Baseline 1: Naive (`lag_1h`) | 36,54 | 34,17 | 21,29 | 0,8639 | 24,02% | 40,74% |

- **Verdict & Pembahasan Ilmiah (`12_model_comparison.png`):** Seluruh tiga model MLlib mengungguli kedua baseline dengan selisih besar. Menariknya, meskipun hipotesis awal memperkirakan `GBTRegressor` terbaik, hasil empiris pada Validation maupun Test menunjukkan **`RandomForestRegressor(trees=60, depth=10)`** secara konsisten unggul (**Test RMSE 22,20; MAE 13,31; $R^2$ 0,9426; WAPE 15,01%**) dan **menurunkan RMSE sebesar 32,06% dibandingkan Baseline Seasonal Naive (`lag_168h`)**. Keunggulan RF atas GBT pada grid ringan Colab kemungkinan disebabkan kedalaman pohon `maxDepth=10` (vs GBT `maxDepth=7`, `maxIter=40`) yang lebih leluasa menangkap interaksi non-linier antara zona, jam, dan *lag*, sekaligus menekan varians melalui *bagging* 60 pohon. Pada Test Set, `GBTRegressor` dan `LinearRegression` nyaris setara (RMSE 23,40 vs 23,41).
- **Feature Importance (`13_feature_importance.png`):** Lima fitur paling menentukan pada model terbaik adalah **`lag_168h` (43,03%)**, **`lag_1h` (22,70%)**, **`zone_hour_mean_train` (13,14%)**, **`lag_24h` (7,41%)**, dan **`rolling_mean_3h` (5,06%)** — gabungan 5 fitur ini menyumbang 91,34% dari total *feature importance*, dengan pola mingguan (`lag_168h`) sebagai petunjuk paling dominan.
- **Aktual vs Prediksi 3 Zona selama 1 Minggu (`14_actual_vs_pred_3zones.png`, 3–9 Juni 2024):**
  - Zona Sangat Ramai — **Midtown Center (Manhattan)**: MAE = **27,31 trip/jam**.
  - Zona Sedang — **Flatiron (Manhattan)**: MAE = **11,85 trip/jam**.
  - Zona Sepi (dalam Top 50) — **Central Harlem (Manhattan)**: MAE = **4,33 trip/jam**.
  - *Temuan kunci (pengamatan visual grafik):* Pada **Senin, 3 Juni 2024**, garis Baseline Seasonal Naive (`lag_168h`) tampak jauh di bawah permintaan aktual di Midtown Center dan Flatiron karena 7 hari sebelumnya (27 Mei) adalah hari libur *Memorial Day*. `RandomForestRegressor` juga masih berada di bawah aktual pada hari itu, tetapi jaraknya lebih dekat karena model tidak hanya bergantung pada `lag_168h`, melainkan juga pada `lag_1h` dan `zone_hour_mean_train`.
- **Analisis Error (`15_error_analysis_hour_borough.png`):**
  - **Per Jam:** RMSE absolut tertinggi terjadi pada **pukul 23:00 (RMSE 32,09**, rata-rata aktual 95,4 trip/jam) saat lonjakan kehidupan malam dan kedatangan pesawat larut malam, sedangkan WAPE relatif tertinggi pada **pukul 04:00 (WAPE 30,95%**, rata-rata aktual hanya 11,4 trip/jam).
  - **Per Borough (dalam Top 50 Zona):** **Queens** (JFK & LaGuardia, $n=2.160$, rata-rata 122,8 trip/jam) mencatat RMSE **36,39** (WAPE **18,41%**), lebih tinggi dibandingkan **Manhattan** ($n=33.840$, rata-rata 86,5 trip/jam) dengan RMSE **20,97** (WAPE **14,70%**). Permintaan bandara diduga kuat dipengaruhi jadwal pendaratan pesawat yang bersifat *bursty*, sementara data jadwal penerbangan belum dimasukkan sebagai fitur.
  - **5 Error Terbesar di Test Set:** (1) **JFK Airport, Kamis 27 Juni 2024 pukul 01:00** — aktual **335** vs prediksi **74,28** (error 260,72); (2) **West Village, Sabtu 1 Juni 01:00** — 553 vs 307,57 (error 245,43); (3) **East Village, Minggu 2 Juni 01:00** — 606 vs 367,34 (error 238,66); (4) **LaGuardia Airport, Minggu 2 Juni 21:00** — 470 vs 233,1 (error 236,9); (5) **Greenwich Village South, Sabtu 1 Juni 01:00** — 457 vs 232,24 (error 224,76). Tidak satu pun bertepatan dengan hari libur (`is_holiday = 0`). Polanya terbagi dua: lonjakan dini hari akhir pekan di kawasan Village (kemungkinan terkait kehidupan malam) dan lonjakan mendadak di bandara (diduga terkait kedatangan penerbangan). Pada kelima kasus model memprediksi **terlalu rendah** (*under-prediction*), artinya lonjakan tiba-tiba yang tidak tercermin pada pola historis masih menjadi kelemahan utama model.

## 4.7 Insight Bisnis, Demo Delta Lake Time Travel, & Kebijakan Retensi (Fase 8)
### Rekomendasi Alokasi Armada (`16_fleet_allocation_recommendation.png`)
Pada simulasi *serving* jam sibuk sore *weekday* (**Jumat, 7 Juni 2024 pukul 18:00**, total prediksi Top 50 zona = **8.016,5 trip/jam**) dengan total simulasi **500 unit armada aktif** (**450 unit** dialokasikan proporsional + **50 unit / 10% cadangan dinamis** untuk meredam ketidakpastian berbasis WAPE 15,01%):

**Tabel 4.7 Simulasi Rekomendasi Alokasi Armada Top 5 Zona (`2024-06-07 18:00:00`)**

| Peringkat | Zona Pickup | Borough | Prediksi (trip/jam) | Aktual (trip/jam) | Pangsa (%) | Alokasi Disarankan (Unit) |
|---:|---|---|---:|---:|---:|---:|
| 1 | Midtown Center | Manhattan | 455,46 | 482 | 5,68% | **26 unit** |
| 2 | Upper East Side North | Manhattan | 438,59 | 418 | 5,47% | **25 unit** |
| 3 | Upper East Side South | Manhattan | 438,33 | 375 | 5,47% | **25 unit** |
| 4 | Midtown East | Manhattan | 285,05 | 272 | 3,56% | **16 unit** |
| 5 | Murray Hill | Manhattan | 274,00 | 313 | 3,42% | **15 unit** |

Sebagian besar prediksi cukup dekat dengan realisasi aktual (misalnya Midtown Center diprediksi 455,46 vs aktual 482; Midtown East 285,05 vs 272), namun ada juga yang meleset cukup jauh, seperti Upper East Side South (438,33 vs 375, selisih 63,33) dan Murray Hill (274,00 vs 313, selisih 39). Karena itulah 10% armada (50 unit) disiagakan sebagai cadangan dinamis, sehingga perusahaan tetap dapat mengerahkan armada 30–60 menit sebelum jam sibuk sambil meredam ketidakpastian prediksi.

### Hasil Demo Delta Lake ACID & Time Travel
Tabel `gold/demand_hourly_delta` ditulis dalam format **Delta** (Version 0, ukuran **3,15 MB**). Selanjutnya dilakukan satu transaksi ACID **`UPDATE`** untuk koreksi audit pada zona **Battery Park City** (`pu_location_id=13`, `2024-01-01 00:00:00`) dari **`14` trip → `19` trip** (+5 trip susulan, Version 1, ukuran **3,66 MB**).
- **`DESCRIBE HISTORY`** mencatat secara transaksional Version 0 (`WRITE`) dan Version 1 (`UPDATE`) lengkap dengan *timestamp* dan predikat kondisi.
- Pembacaan **`versionAsOf=0`** mengembalikan nilai historis **`14` trip secara utuh**, sedangkan pembacaan versi terbaru mengembalikan **`19` trip**.
- Kenaikan ukuran folder sebesar **+0,52 MB (≈ +16%)** hanya dari satu `UPDATE` membuktikan secara nyata risiko ***storage bloat*** fitur *Time Travel* (bahan diskusi Pertemuan 4 Slide 25). Pada produksi, perintah **`VACUUM delta.`path` RETAIN 168 HOURS`** wajib dijadwalkan untuk membersihkan berkas versi usang secara berkala.

### Tabel 4.8 Kebijakan Retensi Usulan per Zona (Kaitan Pertemuan 4 Slide 23–24)
| Zona / Aset | Retensi Aktif | Arsip (*Cold Storage*) | Hapus Permanen | Justifikasi Tata Kelola |
|---|---|---|---|---|
| **Bronze (`bronze/`)** | 1 tahun | Tahun ke-2 s.d. 5 | > 5 tahun | Audit sumber & *reprocessing/replay* (*immutability*) |
| **Quarantine / DLQ** | 30–90 hari | Ringkasan agregat permanen | > 90 hari | Investigasi *root cause* oleh *Data Engineer/Steward* |
| **Silver (`silver/`)** | 2–3 tahun | Tahun ke-4 s.d. 5 | > 5 tahun | Pelatihan ulang model lintas musim |
| **Gold (`gold/`)** | 3–5 tahun | > 5 tahun | Sesuai kebijakan bisnis | *Single source of truth* BI & ML (sangat ringan, Zstd) |
| **Delta Log (`VACUUM`)** | 7–30 hari | Snapshot akhir bulan | Otomatis via `VACUUM` | Mencegah *storage bloat* & degradasi metadata `_delta_log` |

## 4.8 Ringkasan Waktu Eksekusi & Catatan Penyesuaian
**Tabel 4.9 Log Durasi Eksekusi Tiap Fase di Google Colab (`reports/phase_timings.csv`)**

| Fase | Durasi (detik) | Durasi (menit) | Catatan Output Utama |
|---|---:|---:|---|
| Fase 1 — Setup & Konfigurasi | 82,78 | 1,38 | Spark 3.5.10, Delta=True |
| Fase 2 — Ingestion ke Bronze | 38,27 | 0,64 | 20.332.093 baris, 326,10 MB |
| Fase 3 — Validasi, Data Contract & DLQ | 185,88 | 3,10 | Valid=19.213.874, DLQ=1.118.219 |
| Fase 4 — Transformasi ke Silver | 222,49 | 3,71 | 19.213.874 baris, 627,80 MB |
| Fase 5 — Benchmark Teknis & Data Skew | 254,84 | 4,25 | CSV=666,6 MB vs Zstd=73,8 MB |
| Fase 6 — Gold Layer & EDA (8 Grafik) | 86,48 | 1,44 | Gold=218.400 baris, 2,94 MB Zstd |
| Fase 7 — Feature Engineering & MLlib | 334,38 | 5,57 | Best=RandomForestRegressor, Test RMSE=22,196 |
| Fase 8 — Insight, Delta Time Travel & Retensi | 25,15 | 0,42 | Armada 500 unit + Delta v0→v1 |
| **TOTAL EKSEKUSI END-TO-END** | **1.230,27** | **20,50** | **Memenuhi target ≤ 45 menit ✅** |

**Catatan Penyesuaian & Temuan Operasional (Transparansi Teknis):**
1. **Satu penyesuaian tercatat** (`adjustments` pada `metrics.json`): seluruh keluaran Spark (Silver, Quarantine, Gold, Benchmark, Model) ditulis ke disk lokal VM Colab (`/content/bigdata_work`), bukan langsung ke Google Drive. Alasannya, pada eksekusi sebelumnya *mount* FUSE Google Drive memotong 4 berkas partisi Silver (bulan 1, 2, 4, dan 5) menjadi 0 byte setelah ditulis Spark, sehingga ±391 ribu baris tidak terbaca pada fase berikutnya tanpa memunculkan error. Pada eksekusi final ini seluruh 19.213.874 baris Silver terbaca lengkap di Fase 5 dan Fase 6, serta `gold/` (88 berkas, 12,39 MB) dan `models/` (28 berkas, 4,36 MB) berhasil disalin kembali ke Drive dengan verifikasi ukuran berkas.
2. **Pengaman tambahan**: opsi `spark.sql.files.ignoreCorruptFiles` diset `false` agar berkas rusak langsung memunculkan error (tidak dilewati diam-diam), serta ditambahkan `assert` jumlah baris pada Quarantine, analisis *skew*, dan Gold.
3. **Perbaikan benchmark *partition pruning***: *query* kini dibangun ulang pada setiap pengulangan. Pada versi sebelumnya DataFrame yang sama dieksekusi berulang sehingga Spark memakai ulang hasil *shuffle* dan waktu yang terukur tidak mencerminkan pembacaan data yang sebenarnya.
4. **Kolom `month` dikeluarkan dari fitur model** (26 → 25 fitur) karena nilai bulan pada Validation/Test tidak pernah muncul di Train (lihat Sub-bab 3.4).

---

# BAB V — PENUTUP

## 5.1 Kesimpulan
Menjawab ketiga rumusan masalah pada BAB I berdasarkan bukti empiris:
1. **Pemodelan Prediktif (Utama)**: Pipeline *feature engineering* berbasis Spark Window (`rowsBetween(-N, -1)`) dan *target encoding* khusus Train berhasil mencegah *data leakage* pada *time-based split* (Jan–Apr / Mei / Juni 2024). Model terbaik **`RandomForestRegressor` (60 trees, depth 10)** mencapai **Test RMSE 22,20**, **MAE 13,31**, **$R^2$ 0,9426**, dan **WAPE 15,01%** — **mengalahkan Baseline Seasonal Naive (`lag_168h`, RMSE 32,67) sebesar 32,06%** dan *Baseline Naive* (`lag_1h`, RMSE 34,17) sebesar 35,04%, serta dapat diterjemahkan menjadi rekomendasi alokasi armada per zona (dengan cadangan 10% untuk meredam galat prediksi).
2. **Analisis Deskriptif (EDA)**: 8 grafik EDA membuktikan konsentrasi spasial sangat ekstrem di Manhattan (**89,94%**) dan Queens (**8,58%**, didominasi bandara JFK & LaGuardia), puncak permintaan pada **Kamis pukul 18:00** (9.134 trip/jam), dominasi perjalanan pendek dalam kota (median **1,80 mil** / **12,63 menit**), tarif rata-rata tertinggi saat subuh pukul 05:00 (**USD 26,39**, diduga efek rute bandara), serta korelasi positif lemah antara suhu dan permintaan ($r_{\text{suhu}} = 0{,}294$), sedangkan korelasi curah hujan sangat lemah ($r = 0{,}051$).
3. **Rekayasa Big Data**: Arsitektur Medallion dengan 7 aturan *Data Contract* dan DLQ menyaring 1.118.219 baris anomali (5,50%) dengan rekonsiliasi 100% seimbang (`selisih = 0`). Benchmark pada 3,36 juta baris membuktikan **Parquet-Zstd menghemat disk 9,03×** (73,85 MB vs 666,56 MB CSV) dan **Parquet-Snappy mempercepat query agregasi 14,07×** (0,6825 dtk vs 9,6047 dtk CSV; Zstd 15,06×), didukung *column projection* (hemat 7,78×) dan *partition pruning* (2,84× lebih cepat). Demonstrasi **Delta Lake** membuktikan transaksi ACID, `DESCRIBE HISTORY`, dan *Time Travel* (`versionAsOf=0`). Eksekusi juga memberi pelajaran praktis: penulisan keluaran Spark langsung ke *mount* FUSE Google Drive tidak andal, sehingga dipakai strategi penyimpanan hibrida.

## 5.2 Saran Pengembangan
1. **Streaming & Arsitektur Lambda/Kappa**: Menambahkan **Apache Kafka + Spark Structured Streaming** sebagai *Speed Layer* (atau migrasi penuh ke Kappa) untuk pembaruan prediksi *near real-time* setiap 5–15 menit.
2. **Perluasan Data & Variabel Eksogen**: Memasukkan layanan *Green Taxi* dan *FHV (Uber/Lyft)*, memperpanjang horison ke 12–24 bulan (agar model belajar lebih banyak contoh hari libur seperti *Juneteenth* dan *Memorial Day*), serta menambahkan jadwal pendaratan penerbangan untuk menekan error di Queens (JFK/LaGuardia).
3. **Orkestrasi & Infrastruktur Cloud**: Memindahkan penyimpanan ke **Cloud Object Storage (AWS S3 / GCS)** dengan klaster Spark elastis (*Databricks / EMR / Dataproc*), penjadwalan **Apache Airflow**, dan pemeliharaan `OPTIMIZE ZORDER` + `VACUUM` otomatis.

---

# DAFTAR PUSTAKA

1. Apache Software Foundation. (2024). *Apache Spark 3.5 Documentation — Spark SQL, DataFrames, Datasets, and MLlib*. Diakses dari https://spark.apache.org/docs/latest/
2. Apache Software Foundation. (2024). *Apache Parquet Documentation — File Format, Encodings, and Compression*. Diakses dari https://parquet.apache.org/docs/
3. New York City Taxi and Limousine Commission (NYC TLC). (2024). *TLC Trip Record Data & Yellow Taxi Data Dictionary*. Diakses dari https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
4. Delta Lake Project (Linux Foundation). (2024). *Delta Lake Documentation — ACID Transactions, Time Travel, and Vacuum*. Diakses dari https://docs.delta.io/
5. Open-Meteo. (2024). *Historical Weather API Documentation (ERA5 Reanalysis)*. Diakses dari https://open-meteo.com/en/docs/historical-weather-api
6. Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., & Stoica, I. (2016). Apache Spark: A Unified Engine for Big Data Processing. *Communications of the ACM*, 59(11), 56–65. `[VERIFIKASI DOI]`
7. Armbrust, M., Das, T., Sun, L., Yavuz, B., Zhu, S., Murthy, M., Torres, J., van Hovell, H., Ionescu, A., Łuszczak, A., Świtakowski, M., Szafrański, M., Li, X., Ueshin, T., Mokhtar, M., Boncz, P., Ghodsi, A., Paranjpye, S., Senster, P., Xin, R., & Zaharia, M. (2020). Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores. *Proceedings of the VLDB Endowment*, 13(12), 3411–3424. `[VERIFIKASI DOI]`
8. Armbrust, M., Ghodsi, A., Xin, R., & Zaharia, M. (2021). Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics. *Proceedings of the 11th Annual Conference on Innovative Data Systems Research (CIDR 2021)*. `[VERIFIKASI URL]`
9. Yao, H., Wu, F., Ke, J., Tang, X., Jia, Y., Lu, S., Gong, P., Ye, J., & Li, Z. (2018). Deep Multi-View Spatial-Temporal Network for Taxi Demand Prediction. *Proceedings of the AAAI Conference on Artificial Intelligence (AAAI-18)*, 32(1). `[VERIFIKASI NOMOR HALAMAN/DOI]`
10. Friedman, J. H. (2001). Greedy Function Approximation: A Gradient Boosting Machine. *The Annals of Statistics*, 29(5), 1189–1232. `[VERIFIKASI DOI]`
11. Tim Pengajar Analisis Big Data Prodi Informatika UMM. (2026). *Materi Perkuliahan Pertemuan 1–4: Karakteristik & Ekosistem, Arsitektur Big Data, Pemrosesan Data Terdistribusi, dan Penyimpanan Data Terdistribusi*. Universitas Muhammadiyah Malang.

---

# LAMPIRAN — POTONGAN KODE PENTING

## Lampiran A: Validasi 7 Aturan Data Contract & Multi-Error DLQ (`validate_trips`)
```python
err_array = F.array_remove(
    F.array(
        F.when(F.col("err_out_of_month_range"), F.lit("out_of_month_range")).otherwise(F.lit("")),
        F.when(F.col("err_invalid_duration"), F.lit("invalid_duration")).otherwise(F.lit("")),
        F.when(F.col("err_invalid_trip_distance"), F.lit("invalid_trip_distance")).otherwise(F.lit("")),
        F.when(F.col("err_invalid_fare_or_total"), F.lit("invalid_fare_or_total")).otherwise(F.lit("")),
        F.when(F.col("err_invalid_passenger_count"), F.lit("invalid_passenger_count")).otherwise(F.lit("")),
        F.when(F.col("err_invalid_location_id"), F.lit("invalid_location_id")).otherwise(F.lit("")),
        F.when(F.col("err_duplicate_record"), F.lit("duplicate_record")).otherwise(F.lit("")),
    ),
    "",
)
```

## Lampiran B: Transformasi Silver & Broadcast Join + Partisi Komposit
```python
silver_transformed_df = (
    validated_df.filter(F.col("is_valid"))
    # ... casting tipe presisi, snake_case, & 8 kolom turunan ...
    .join(F.broadcast(pu_lookup), on="pu_location_id", how="left")
    .join(F.broadcast(do_lookup), on="do_location_id", how="left")
)
silver_transformed_df.write.mode("overwrite").option("compression", "snappy").partitionBy("year", "month").parquet(SILVER_TRIPS_DIR)
```

## Lampiran C: Feature Engineering Bebas *Data Leakage* (`rowsBetween(-N, -1)`)
```python
w_zone = Window.partitionBy("pu_location_id").orderBy("pickup_hour_ts")
w_roll_3h = w_zone.rowsBetween(-3, -1)
w_roll_24h = w_zone.rowsBetween(-24, -1)

feat_df = (
    demand_df
    .withColumn("lag_1h", F.lag("trip_count", 1).over(w_zone).cast("double"))
    .withColumn("lag_24h", F.lag("trip_count", 24).over(w_zone).cast("double"))
    .withColumn("lag_168h", F.lag("trip_count", 168).over(w_zone).cast("double"))
    .withColumn("rolling_mean_3h", F.avg("trip_count").over(w_roll_3h).cast("double"))
    .withColumn("rolling_mean_24h", F.avg("trip_count").over(w_roll_24h).cast("double"))
    .filter(F.col("lag_168h").isNotNull())
)
```

## Lampiran D: Demo Delta Lake ACID Update & Time Travel
```python
delta_tbl = DeltaTable.forPath(spark, GOLD_DELTA_DIR)
delta_tbl.update(
    condition=(F.col("pu_location_id") == F.lit(target_zid)) & (F.col("pickup_hour_ts") == F.lit(target_ts_delta)),
    set={"trip_count": F.lit(corrected_trip_cnt)},
)
delta_tbl.history().select("version", "timestamp", "operation", "operationParameters").show(truncate=False)
v0_df = spark.read.format("delta").option("versionAsOf", 0).load(GOLD_DELTA_DIR)
```
