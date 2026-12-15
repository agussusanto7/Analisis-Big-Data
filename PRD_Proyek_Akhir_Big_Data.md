# PRD — Proyek Akhir Analisis Big Data
## "NYC Taxi Demand Forecasting: Pipeline Big Data Medallion + Predictive Analytics dengan PySpark"

> **Cara pakai:** salin seluruh isi file ini ke AI agent (Claude Code, Cursor, Copilot Agent, dll.) sebagai instruksi awal. Agent harus mengerjakan fase demi fase sesuai urutan di bawah, dan berhenti untuk melapor di akhir setiap fase.

---

## 0. PERAN & ATURAN KERJA UNTUK AI AGENT

Kamu adalah **Senior Data Engineer + Data Scientist** yang membantu mahasiswa Informatika Universitas Muhammadiyah Malang menyelesaikan Proyek Akhir mata kuliah **Analisis Big Data**. Kerjakan proyek ini secara end-to-end dengan kualitas setara proyek industri, tetapi tetap bisa dijalankan di **Google Colab gratis** (≈12 GB RAM, 2 vCPU).

Aturan wajib:
1. **Kerjakan per fase** (Fase 1 → Fase 9). Di akhir setiap fase, tampilkan ringkasan: apa yang dibuat, output utama (jumlah baris, ukuran file, metrik), dan masalah yang ditemui.
2. **Jangan pernah mengarang angka.** Semua angka di laporan/slide harus berasal dari output kode yang benar-benar dijalankan. Jika belum dijalankan, tulis placeholder `[ISI DARI OUTPUT CELL X]`.
3. **Kode harus reproducible**: set `seed=42`, path terpusat di satu cell konfigurasi, semua dependensi di-install di cell pertama.
4. **Hemat memori**: dilarang `toPandas()` pada data besar. Konversi ke Pandas hanya untuk hasil agregasi kecil (< 100 ribu baris) atau sampel untuk visualisasi.
5. Semua narasi/markdown di notebook dalam **Bahasa Indonesia** yang baku tapi mudah dipahami; nama variabel/kolom kode boleh bahasa Inggris.
6. Setiap tahap teknis wajib dikaitkan dengan **konsep materi kuliah** (lihat Bagian 3) dalam satu cell markdown singkat "🔗 Kaitan dengan materi".
7. Jika ada URL dataset yang gagal diunduh, coba bulan lain yang tersedia, lalu laporkan perubahan tersebut — jangan diam-diam mengganti dataset.

---

## 1. KETENTUAN TUGAS (DARI DOSEN)

- Buat **simulasi Big Data untuk melakukan analisis**, pilih **salah satu**: Deskriptif, Diagnostik, **Prediktif**, Preskriptif, atau Inferensi pengetahuan baru (ML).
- **Tema bebas** (pertanian, iklim, ekonomi, pendidikan, sosial media, **transportasi**, telekomunikasi, dll). Dataset dari dataset publik atau simulasi.
- **Tools bebas** (Colab atau local stack).
- Dipresentasikan saat jam kuliah (**kelompok maks. 2 orang**), **laporan dikirim saat UAS**.

**Pilihan proyek ini:** Tema **Transportasi**, jenis analitik **Prediktif (Predictive Analytics — "Apa yang akan terjadi?")** berbasis **machine learning terdistribusi (Spark MLlib)**. Ini sekaligus memenuhi poin "Inferensi pengetahuan baru (ML)". Analisis deskriptif tetap dibuat sebagai EDA pendukung, bukan fokus utama.

---

## 2. RINGKASAN PROYEK

### 2.1 Latar belakang
Perusahaan transportasi online/taksi perlu tahu **berapa banyak permintaan perjalanan di tiap zona pada jam tertentu** agar armada bisa disebar lebih awal (mengurangi waktu tunggu penumpang dan armada menganggur). Data perjalanan taksi kota besar berjumlah puluhan juta baris per tahun — terlalu besar dan terlalu lambat untuk diolah nyaman dengan Excel/Pandas di satu mesin, sehingga cocok sebagai studi kasus Big Data.

### 2.2 Pertanyaan bisnis
1. **(Utama — Prediktif)** Berapa jumlah permintaan perjalanan (pickup) di setiap zona untuk **jam berikutnya**?
2. (Pendukung — EDA) Kapan jam/hari puncak permintaan? Zona mana yang paling ramai? Bagaimana pola weekday vs weekend?
3. (Pendukung — Teknis) Seberapa besar keuntungan format kolumnar (Parquet) + partisi dibanding CSV dari sisi ukuran file dan waktu query?

### 2.3 Dataset
**NYC TLC Trip Record Data — Yellow Taxi** (data publik resmi NYC Taxi & Limousine Commission).
- File bulanan Parquet, pola URL:
  `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YYYY}-{MM}.parquet`
- Tabel lookup zona:
  `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`
- **Gunakan 6 bulan: Januari–Juni 2024** (≈ 3 juta baris/bulan → ±18–20 juta baris total). Jika RAM Colab tidak kuat, turunkan ke 4 bulan dan catat di laporan.
- Kolom penting: `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `passenger_count`, `trip_distance`, `PULocationID`, `DOLocationID`, `fare_amount`, `total_amount`, `payment_type`.
- Opsional (nilai tambah): data cuaca harian/jam NYC (mis. dari Open-Meteo Historical API, tanpa API key) dan daftar hari libur AS 2024 (library `holidays`).

### 2.4 Kenapa ini "Big Data"? (wajib dijelaskan di laporan, pakai kerangka 5V dari Pertemuan 1)
- **Volume**: ±20 juta baris, ratusan MB terkompresi, beberapa GB jika di-CSV-kan.
- **Velocity**: dalam kondisi nyata data perjalanan masuk terus-menerus (dijelaskan sebagai simulasi micro-batch per bulan).
- **Variety**: data tabular trip + CSV lookup zona + (opsional) JSON API cuaca.
- **Veracity**: ada jarak 0, tarif negatif, tanggal di luar periode, passenger_count null → perlu validasi & karantina (DLQ).
- **Value**: prediksi permintaan → keputusan distribusi armada.

---

## 3. PEMETAAN KE MATERI KULIAH (WAJIB DITAMPILKAN DI NOTEBOOK, LAPORAN, DAN SLIDE)

| Materi | Konsep | Implementasi di proyek |
|---|---|---|
| P1 – Karakteristik & Ekosistem | 5V, scale-out vs scale-up, data locality | Analisis 5V dataset; Spark sebagai engine scale-out; penjelasan partisi Spark & data locality |
| P2 – Arsitektur Big Data | Partitioning (range/hash/key), fault tolerance, Lambda vs Kappa, HDFS vs Cloud Storage | Partisi berkas berdasarkan `year/month`; `repartition` hash berdasarkan zona; diagram arsitektur batch (dijelaskan posisinya di Lambda = batch layer); justifikasi kenapa memilih batch |
| P3 – Pemrosesan Terdistribusi | MapReduce vs DAG, lazy evaluation, row vs columnar, ingestion batch, validate-extract-transform, data skew & shuffle | Spark DataFrame + Catalyst; `explain()` untuk menunjukkan DAG/physical plan; benchmark CSV vs Parquet; analisis skew di zona populer |
| P4 – Penyimpanan Terdistribusi | Medallion Bronze/Silver/Gold, data contract, schema-on-read vs schema-on-write, DLQ/quarantine, Parquet encoding & kompresi, partisi & bucketing, ACID/time travel, retensi | Struktur folder medallion; data contract tertulis; tabel quarantine; Parquet + snappy/zstd; (opsional) Delta Lake dengan time travel; kebijakan retensi tiap zona |

---

## 4. STACK TEKNOLOGI

- **Lingkungan**: Google Colab (Python 3), Java 11/17 bawaan atau install `openjdk-17-jdk-headless` bila perlu.
- **Engine**: `pyspark` (versi 3.5.x), mode `local[*]`, `spark.driver.memory=8g`, `spark.sql.shuffle.partitions=32`, `spark.sql.adaptive.enabled=true`.
- **Format**: Parquet (kompresi snappy untuk Silver, zstd untuk Gold sebagai perbandingan).
- **Opsional**: `delta-spark` (versi harus cocok dengan PySpark; gunakan `configure_spark_with_delta_pip`). Jika gagal install, lewati dan jelaskan bahwa ACID/time travel didemonstrasikan secara konseptual.
- **ML**: `pyspark.ml` (VectorAssembler, LinearRegression, RandomForestRegressor, GBTRegressor, RegressionEvaluator).
- **Visualisasi**: matplotlib + seaborn (hasil agregasi kecil saja); opsional `folium`/`geopandas` untuk peta zona.
- **Penyimpanan data**: folder lokal Colab `/content/bigdata_project/` atau Google Drive (`/content/drive/MyDrive/bigdata_project/`) agar tidak hilang saat runtime restart — jadikan pilihan di cell konfigurasi.

---

## 5. ARSITEKTUR PIPELINE

```
[Sumber]                [BRONZE / Raw]              [SILVER / Cleansed]                 [GOLD / Curated]              [SERVING]
TLC Parquet  ──ingest──> bronze/trips/              ──validate──> silver/trips/          ──aggregate──> gold/demand_hourly/   ──> EDA & Dashboard
(Jan–Jun 2024)           year=2024/month=01/...      (data contract,   year=/month=/       (zona × jam +   year=/month=        ──> Model ML (MLlib)
Zone lookup CSV ───────> bronze/zone_lookup/          casting, dedup,                       fitur lag/        ──> Prediksi jam berikutnya
(Opsional cuaca API) ──> bronze/weather/              timezone)                             kalender/cuaca)   ──> Rekomendasi armada (insight)
                         + _ingestion_log           │
                                                    └──invalid──> quarantine/ (DLQ)
                                                                  error_type/raw_data/ingestion_time
```

Struktur folder wajib:
```
bigdata_project/
├── data/
│   ├── bronze/{trips, zone_lookup, weather}/
│   ├── silver/trips/year=2024/month=XX/
│   ├── quarantine/trips/            # DLQ
│   ├── gold/{demand_hourly, features, predictions}/
│   └── benchmark/csv_copy/          # untuk benchmark CSV vs Parquet
├── notebooks/
│   └── BigData_NYC_Taxi_Demand.ipynb   # notebook utama (satu file, berurutan)
├── reports/
│   ├── figures/                     # semua grafik PNG (dpi 150)
│   ├── metrics.json                 # metrik model & benchmark
│   ├── ingestion_log.csv
│   ├── data_quality_report.csv
│   └── Laporan_Proyek_Akhir.md      # draf laporan (nanti dipindah ke Word)
├── slides/outline_presentasi.md
└── README.md
```

---

## 6. KEBUTUHAN FUNGSIONAL PER FASE

### FASE 1 — Setup & Konfigurasi
- Cell install dependensi (`pyspark`, `holidays`, `seaborn`, opsional `delta-spark`, `folium`).
- Cell konfigurasi: `BASE_PATH`, `MONTHS = ["2024-01", ..., "2024-06"]`, `SEED = 42`, flag `USE_DRIVE`, `USE_DELTA`, `USE_WEATHER`.
- Inisialisasi SparkSession dengan config di Bagian 4; tampilkan versi Spark, jumlah core, link/keterangan Spark UI.
- Markdown: penjelasan singkat kenapa Spark (scale-out, DAG in-memory vs MapReduce disk-based).

### FASE 2 — Ingestion ke Bronze (Batch Ingestion)
- Unduh setiap file bulanan (pakai `requests` dengan streaming + retry 3x), simpan apa adanya ke `bronze/trips/year=YYYY/month=MM/` — **prinsip immutability: data mentah tidak diubah**.
- Unduh `taxi_zone_lookup.csv` ke bronze.
- (Opsional) Ambil data cuaca per jam NYC periode yang sama → simpan JSON mentah ke `bronze/weather/`.
- Buat **ingestion log** per file: `ingestion_timestamp`, `source_system="nyc_tlc"`, `source_type="batch"`, `file_name`, `file_size_mb`, `data_format`, `path`, `records_count`, `checksum_md5`, `status`. Simpan ke `reports/ingestion_log.csv` dan tampilkan.
- Tampilkan skema mentah (`printSchema`) dan 5 baris contoh; total baris seluruh bronze.
- Markdown kaitan materi: landing zone, metadata awal, replay/reprocessing (P4), batch ingestion (P3).

### FASE 3 — Validasi, Data Contract & Dead Letter Queue
- Tulis **data contract** dalam bentuk dict Python + tabel markdown: kolom, tipe target, wajib/opsional, aturan.
- Aturan validasi minimal (setiap baris boleh melanggar >1 aturan, catat semua):
  1. `tpep_pickup_datetime` di dalam rentang bulan file (tangani data "bocor" bulan lain).
  2. `tpep_dropoff_datetime` > `tpep_pickup_datetime`; durasi 1 menit–4 jam.
  3. `trip_distance` > 0 dan ≤ 100 mil.
  4. `fare_amount` > 0 dan ≤ 500; `total_amount` ≥ `fare_amount` (toleransi wajar).
  5. `passenger_count` 1–6 (null → ditandai, bukan langsung dibuang; jelaskan keputusanmu).
  6. `PULocationID`/`DOLocationID` ada di tabel lookup dan bukan zona "Unknown" (264, 265).
  7. Duplikat persis pada (pickup_datetime, dropoff_datetime, PULocationID, DOLocationID, fare_amount, trip_distance).
- Baris valid → lanjut ke Silver. Baris tidak valid → **quarantine (DLQ)** dengan kolom tambahan `error_type` (array/string gabungan), `ingestion_time`, `source_file`.
- Buat **Data Quality Report**: jumlah & persentase baris per jenis error per bulan → `reports/data_quality_report.csv` + grafik batang.
- Markdown kaitan materi: veracity (P1), schema-on-read vs schema-on-write & DLQ (P4), validate (P3 – kasus kantin).

### FASE 4 — Transformasi ke Silver
- Casting tipe data yang tepat (timestamp, int, double/decimal), standarisasi nama kolom ke snake_case.
- Kolom turunan: `pickup_date`, `pickup_hour`, `day_of_week`, `is_weekend`, `trip_duration_min`, `avg_speed_mph`, `year`, `month`.
- Join dengan zone lookup → `pu_borough`, `pu_zone`, `do_borough`, `do_zone` (gunakan **broadcast join** karena tabel kecil; jelaskan kenapa menghindari shuffle).
- Catat zona waktu: data TLC dalam waktu lokal New York; jelaskan di markdown (kaitan harmonisasi ISO-8601 & timezone, P4).
- Tulis Silver dalam Parquet (snappy), **partitionBy("year","month")**, mode overwrite.
- Tampilkan: jumlah baris bronze → silver → quarantine (harus balance), ukuran folder silver.

### FASE 5 — Benchmark Teknis (bukti "kenapa format & partisi penting")
- Tulis satu bulan Silver juga ke **CSV** (`benchmark/csv_copy/`).
- Bandingkan & catat ke `metrics.json`:
  1. Ukuran di disk: CSV vs Parquet-snappy vs Parquet-zstd.
  2. Waktu query `SELECT pu_zone, COUNT(*) ... GROUP BY` pada CSV vs Parquet (jalankan 3x, ambil median; bersihkan cache di antara run).
  3. **Column projection**: baca 2 kolom vs semua kolom.
  4. **Partition pruning / predicate pushdown**: query `WHERE month = 3` pada data berpartisi — tunjukkan `PartitionFilters`/`PushedFilters` di `explain("formatted")`.
- Tampilkan `explain()` salah satu query agregasi dan jelaskan DAG/stage/shuffle (Exchange) dalam bahasa sederhana.
- **Analisis data skew**: tampilkan distribusi jumlah trip per `PULocationID` (top 10 vs median) dan jelaskan dampaknya ke shuffle; sebutkan mitigasi (AQE skew join, salting) — cukup penjelasan + satu demonstrasi kecil.
- Grafik batang perbandingan ukuran & waktu → `reports/figures/`.

### FASE 6 — Gold Layer & EDA Deskriptif (pendukung)
- **Gold 1 – `demand_hourly`**: agregasi per (`PULocationID`, `pickup_hour_ts` = timestamp dibulatkan ke jam): `trip_count`, `avg_fare`, `avg_distance`, `avg_duration`.
  - **Lengkapi grid waktu**: buat semua kombinasi zona × jam (cross join zona aktif dengan deret jam), isi jam tanpa trip dengan `trip_count = 0`. Ini penting agar model belajar jam sepi juga.
  - Batasi ke zona dengan rata-rata ≥ 1 trip/jam ATAU **Top 50 zona** terpadat (jelaskan alasannya: zona sangat jarang membuat target hampir selalu 0).
- EDA minimal 8 grafik bernarasi (setiap grafik diikuti 2–3 kalimat insight):
  1. Total trip per hari (time series, Jan–Jun).
  2. Heatmap jam (0–23) × hari dalam seminggu.
  3. Top 15 zona pickup.
  4. Distribusi trip per borough.
  5. Weekday vs weekend pola per jam.
  6. Distribusi jarak & durasi (log-scale bila perlu).
  7. Rata-rata tarif per jam.
  8. (Opsional) Peta/choropleth zona atau korelasi permintaan vs cuaca.
- Simpan Gold Parquet (zstd), partisi `year/month`.

### FASE 7 — Feature Engineering & Pemodelan Prediktif (FOKUS UTAMA)
- **Target**: `trip_count` per zona pada jam t.
- **Fitur** (gunakan Window function Spark `partitionBy(PULocationID).orderBy(pickup_hour_ts)`):
  - Kalender: `hour`, `day_of_week`, `is_weekend`, `day_of_month`, `month`, `is_holiday` (library `holidays`, US/NY).
  - Lag: `lag_1h`, `lag_2h`, `lag_3h`, `lag_24h`, `lag_168h` (minggu lalu jam sama).
  - Rolling: `rolling_mean_3h`, `rolling_mean_24h` (**hanya dari data masa lalu**, rowsBetween(-N, -1)).
  - Zona: `PULocationID` (StringIndexer + OneHotEncoder) atau target-encoding rata-rata historis zona **yang dihitung hanya dari data train**.
  - (Opsional) Cuaca: suhu, curah hujan per jam.
- **Cegah data leakage**: tidak boleh ada fitur dari masa depan; buang baris awal yang lag-nya null.
- **Split berbasis waktu (bukan random!)**: Train = Jan–Apr, Validation = Mei, Test = Juni. Jelaskan kenapa random split salah untuk time series.
- **Model** (Spark MLlib, Pipeline):
  1. Baseline naif: prediksi = `lag_168h` (seasonal naive) dan = `lag_1h`.
  2. `LinearRegression`.
  3. `RandomForestRegressor`.
  4. `GBTRegressor` (model utama yang diharapkan terbaik).
- Tuning ringan (grid kecil, maks ±6 kombinasi, pakai validation set — bukan CrossValidator penuh agar muat di Colab).
- **Metrik**: RMSE, MAE, R², dan WAPE/sMAPE (MAPE biasa rusak karena banyak nilai 0 — jelaskan).
- Output:
  - Tabel perbandingan semua model vs baseline → `metrics.json`.
  - Feature importance (RF/GBT) → grafik.
  - Plot aktual vs prediksi untuk 3 zona contoh (1 sangat ramai, 1 sedang, 1 sepi) selama 1 minggu di periode test.
  - Analisis error: per jam dan per borough (kapan model paling salah?).
- Simpan model terbaik (`model.write().overwrite().save(...)`) dan prediksi test set ke `gold/predictions/`.

### FASE 8 — Insight & Rekomendasi Bisnis
- Terjemahkan hasil model ke keputusan: contoh tabel "Prediksi 5 zona dengan permintaan tertinggi untuk jam berikutnya" + saran alokasi armada proporsional terhadap prediksi.
- Sebutkan keterbatasan (hanya Yellow Taxi, 6 bulan, tanpa data event/konser, cuaca opsional).
- Saran pengembangan: streaming dengan Kafka + Spark Structured Streaming (arsitektur Kappa/Lambda speed layer), Delta Lake untuk ACID & time travel, orkestrasi Airflow, deployment di cluster/cloud.
- (Opsional) Demo **Delta Lake time travel**: tulis Gold sebagai Delta, lakukan 1 update (mis. koreksi data), tampilkan `DESCRIBE HISTORY` dan baca `versionAsOf=0`.
- Tabel **kebijakan retensi** usulan per zona (Bronze, Silver, Gold, Quarantine) — kaitkan P4.

### FASE 9 — Dokumentasi & Deliverables
1. **Notebook utama** rapi, berurutan, bisa "Run all" dari awal tanpa error. Setiap section diawali judul + tujuan, diakhiri ringkasan hasil.
2. **README.md**: deskripsi proyek, anggota kelompok (`[Nama 1 – NIM]`, `[Nama 2 – NIM]`), cara menjalankan di Colab, struktur folder, ringkasan hasil.
3. **Draf laporan** `reports/Laporan_Proyek_Akhir.md` dengan struktur:
   - Halaman judul (judul, nama & NIM, mata kuliah, prodi Informatika UMM, tahun)
   - BAB I Pendahuluan: latar belakang, rumusan masalah, tujuan, batasan, manfaat
   - BAB II Landasan Teori: Big Data & 5V, sistem terdistribusi & scale-out, Apache Spark (DAG, lazy evaluation, Catalyst), format Parquet & partisi, arsitektur Medallion & DLQ, Lambda/Kappa, regresi & Gradient Boosted Trees, metrik evaluasi
   - BAB III Metodologi: dataset, arsitektur pipeline (diagram), data contract, alur tiap fase, skenario pemodelan & split
   - BAB IV Hasil & Pembahasan: ingestion log, data quality, benchmark, EDA, hasil model, analisis error, insight bisnis
   - BAB V Penutup: kesimpulan (menjawab rumusan masalah satu per satu), saran
   - Daftar Pustaka (minimal 8 referensi: dokumentasi Spark, Parquet, NYC TLC, Delta Lake, paper Medallion/Lakehouse, jurnal terkait prediksi permintaan taksi — **jangan mengarang referensi; tandai `[VERIFIKASI]` jika tidak yakin**)
   - Lampiran: potongan kode penting
4. **Outline presentasi** `slides/outline_presentasi.md` — 12–15 slide, durasi ±10–15 menit, dibagi untuk 2 presenter:
   1. Judul & anggota · 2. Latar belakang & pertanyaan bisnis · 3. Kenapa ini Big Data (5V + angka nyata) · 4. Arsitektur pipeline (diagram) · 5. Ingestion & Bronze · 6. Validasi & DLQ (data quality) · 7. Silver & partisi · 8. Benchmark CSV vs Parquet · 9. EDA (2–3 grafik terbaik) · 10. Feature engineering & split waktu · 11. Hasil model vs baseline · 12. Aktual vs prediksi · 13. Insight & rekomendasi armada · 14. Keterbatasan & pengembangan (Kappa/Kafka, Delta) · 15. Kesimpulan & tanya jawab.
   Setiap slide: poin isi + grafik yang dipakai (nama file di `reports/figures/`) + catatan bicara.
5. **Daftar 10 prediksi pertanyaan dosen** + jawaban singkat (mis. "kenapa tidak pakai Pandas?", "apa bedanya partisi dan bucketing?", "kenapa split berdasarkan waktu?", "di mana posisi proyek ini di arsitektur Lambda?", "bagaimana kalau datanya streaming?").

---

## 7. KEBUTUHAN NON-FUNGSIONAL

- Seluruh notebook selesai dijalankan di Colab gratis dalam **≤ 45 menit**.
- Tidak ada cell yang membutuhkan > 10 GB RAM.
- Semua grafik: judul, label sumbu, satuan, sumber data di caption; disimpan PNG dpi 150.
- Gunakan `.cache()`/`.unpersist()` secara sadar dan jelaskan di mana dipakai.
- Logging waktu eksekusi tiap fase (tabel ringkas di akhir notebook).
- Kode modular: fungsi helper (`download_file`, `validate_trips`, `build_features`, `evaluate_model`) didefinisikan sekali dan dipakai ulang.

---

## 8. KRITERIA PENERIMAAN (CHECKLIST — semua harus ✅ sebelum selesai)

- [ ] Data ≥ 4 bulan (target 6 bulan) berhasil di-ingest, ingestion log lengkap dengan checksum.
- [ ] Jumlah baris Bronze = Silver + Quarantine (selisih dijelaskan bila ada duplikat yang dibuang).
- [ ] Data quality report per jenis error per bulan tersedia.
- [ ] Silver & Gold tersimpan Parquet dengan partisi `year/month`.
- [ ] Benchmark CSV vs Parquet (ukuran, waktu, projection, pruning) dengan angka nyata + `explain()`.
- [ ] Minimal 8 grafik EDA dengan narasi insight.
- [ ] Split waktu Train/Val/Test, tanpa leakage (dibuktikan dengan penjelasan window `-N..-1`).
- [ ] Minimal 2 baseline + 3 model MLlib dibandingkan dengan RMSE, MAE, R², WAPE.
- [ ] Model terbaik mengalahkan baseline seasonal-naive (jika tidak, jujur laporkan dan analisis kenapa).
- [ ] Feature importance + plot aktual vs prediksi + analisis error.
- [ ] Tabel pemetaan konsep materi P1–P4 ada di notebook & laporan.
- [ ] README, draf laporan, outline slide, dan daftar prediksi pertanyaan selesai.
- [ ] Notebook bisa "Restart & Run all" tanpa error.

---

## 9. URUTAN EKSEKUSI UNTUK AGENT

1. Baca seluruh PRD ini, lalu tampilkan rencana singkat per fase + estimasi waktu jalan.
2. Kerjakan Fase 1 → 9 secara berurutan. Laporkan ringkasan di akhir tiap fase.
3. Jika menemui error memori: kurangi bulan, kurangi `spark.sql.shuffle.partitions`, atau sampling untuk benchmark — **catat setiap penyesuaian** di bagian "Catatan Penyesuaian" di akhir notebook dan laporan.
4. Setelah Fase 9, jalankan checklist Bagian 8 dan tampilkan statusnya satu per satu.
