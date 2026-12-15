# Outline Presentasi Proyek Akhir Analisis Big Data
## NYC Taxi Demand Forecasting: Pipeline Big Data Medallion + Predictive Analytics dengan PySpark

- **Jumlah Slide:** 15 Slide
- **Estimasi Durasi Total:** ±12–14 menit (target 10–15 menit)
- **Pembagian Presenter (Kelompok 2 Orang):**
  - **Presenter 1 — Data Engineering & Arsitektur (Slide 1–8, ±6,5 menit):** Konteks bisnis, 5V/7V, Arsitektur Medallion, Bronze Ingestion, Validasi & DLQ, Silver & Broadcast Join, Benchmark CSV vs Parquet & Data Skew.
  - **Presenter 2 — Data Science, MLlib & Governance (Slide 9–15, ±6,5 menit):** EDA terbaik, Feature Engineering anti-leakage & split waktu, Evaluasi Model vs Baseline, Aktual vs Prediksi & Error Analysis, Rekomendasi Armada, Delta Lake Time Travel & Retensi, dan Kesimpulan.

---

## SLIDE 1 — Judul & Identitas Kelompok
- **Presenter:** Presenter 1 · **Durasi:** ~30 detik
- **Grafik:** *(Cover bersih — logo UMM / Prodi Informatika + ikon arsitektur Medallion)*
- **Poin Isi Slide:**
  - Judul: **NYC Taxi Demand Forecasting: Pipeline Big Data Medallion + Predictive Analytics dengan PySpark**
  - Mata Kuliah: Analisis Big Data — Prodi Informatika, Universitas Muhammadiyah Malang
  - Anggota Kelompok: Agus Susanto (202310370311373) & Boby Yohansyah (202310370311374)
  - Fokus Analitik: **Predictive Analytics** berbasis *Spark MLlib* (didukung EDA Deskriptif & Benchmark Teknis)
- **Catatan Bicara (*Speaker Notes*):**
  > "Assalamu'alaikum warahmatullahi wabarakatuh. Kami dari kelompok ini akan mempresentasikan proyek akhir Analisis Big Data bertema transportasi dengan fokus *Predictive Analytics*, yaitu peramalan permintaan taksi NYC per zona per jam menggunakan arsitektur Medallion dan Apache Spark MLlib."

---

## SLIDE 2 — Latar Belakang & Pertanyaan Bisnis
- **Presenter:** Presenter 1 · **Durasi:** ~45 detik
- **Grafik:** *(Diagram masalah ketidakseimbangan supply armada vs demand penumpang)*
- **Poin Isi Slide:**
  - **Masalah Bisnis:** Armada menumpuk di zona sepi → rugi operasional; armada kurang di jam sibuk → penumpang menunggu lama & pindah kompetitor.
  - **Mengapa Tidak Excel/Pandas?** Lebih dari **20,33 juta transaksi** hanya dalam 6 bulan — lambat dan rawan *Out-of-Memory* pada pemrosesan *single-machine*.
  - **3 Pertanyaan Bisnis:**
    1. *(Utama — Prediktif)* Berapa jumlah permintaan *pickup* di tiap zona untuk **jam berikutnya**?
    2. *(EDA)* Kapan jam/hari puncak, zona terpadat, dan bagaimana pengaruh cuaca?
    3. *(Teknis)* Seberapa besar keuntungan Parquet + partisi dibanding CSV?
- **Catatan Bicara:**
  > "Masalah inti yang kami selesaikan adalah bagaimana perusahaan transportasi menebak permintaan 1 jam ke depan di tiap zona agar armada ditempatkan secara proaktif, bukan reaktif setelah terjadi antrean."

---

## SLIDE 3 — Mengapa Ini Big Data? (Kerangka 5V + 2V = 7V)
- **Presenter:** Presenter 1 · **Durasi:** ~50 detik
- **Grafik:** *(Infografis ringkas 5V + 2V dari Pertemuan 1)*
- **Poin Isi Slide:**
  - **Volume:** 6 bulan NYC Yellow Taxi (Jan–Jun 2024) = **20.332.093 baris** (326,10 MB Parquet; setara **±4 GB** jika CSV — 1 bulan CSV saja 666,56 MB).
  - **Velocity:** Simulasi *micro-batch* periodik bulanan (di produksi masuk *real-time* tiap detik).
  - **Variety:** 3 format nyata — **Parquet** (trip), **CSV** (265 zona lookup), **JSON** (4.368 jam cuaca Open-Meteo API).
  - **Veracity:** **5,50%** (1.118.219 baris) data mentah melanggar aturan + **8,77%** (1.783.886 baris) `passenger_count = NULL`.
  - **Value:** Model MLlib menurunkan error RMSE **32,06%** → rekomendasi alokasi armada.
  - **+ Variability & Visualisation (7V):** Pola ekstrem *weekday/weekend*/cuaca diringkas menjadi **16 grafik PNG (150 dpi)**.
- **Catatan Bicara:**
  > "Sesuai Pertemuan 1, proyek ini memenuhi 5V sekaligus 7V dengan angka nyata. Dimensi *Variety* kami buktikan langsung dengan menggabungkan Parquet, CSV, dan JSON API cuaca, serta *Veracity* yang membuktikan lebih dari 1,1 juta baris data mentah bermasalah."

---

## SLIDE 4 — Arsitektur Pipeline Medallion & Pemetaan Materi Kuliah
- **Presenter:** Presenter 1 · **Durasi:** ~60 detik
- **Grafik:** *(Diagram alir Medallion: Sumber → Bronze → Silver + Quarantine/DLQ → Gold → Serving/MLlib)*
- **Poin Isi Slide:**
  - **Stack:** Google Colab (≈12 GB RAM, 2 vCPU) · **`PySpark 3.5.10`** (`local[*]`, AQE aktif) · Parquet (Snappy & Zstd) · **Delta Lake (aktif)** · `Spark MLlib`.
  - **Waktu Eksekusi Total:** **20,50 menit** (target ≤ 45 menit, 0 error).
  - **Penyimpanan Hibrida:** Bronze & laporan di Google Drive; keluaran Spark di disk lokal Colab (FUSE Drive pernah memotong 4 berkas Silver jadi 0 byte), lalu Gold & model disalin balik ke Drive.
  - **Posisi Arsitektur (P2):** Berperan sebagai **Batch Layer** dalam Arsitektur Lambda.
  - **Anti *Over-Engineering* (P1 Slide 20):** Tidak memaksakan Kafka/Airflow karena sumber data bersifat rilis batch bulanan.
  - **Kaitan P1–P4:** Scale-out/Locality (P1) · Composite Partitioning/Lambda (P2) · DAG/Catalyst/Skew (P3) · Medallion/Data Contract/DLQ/ACID/Retensi (P4).
- **Catatan Bicara:**
  > "Pipeline berjalan tuntas dalam 20,50 menit di Colab gratis dengan seluruh komponen Medallion dan Delta Lake aktif. Sengaja kami tidak memasang Kafka di simulasi ini untuk menghindari *over-engineering* sebagaimana ditekankan di Pertemuan 1."

---

## SLIDE 5 — Fase 2: Batch Ingestion & Zona Bronze (*Immutable*)
- **Presenter:** Presenter 1 · **Durasi:** ~45 detik
- **Grafik:** *(Cuplikan tabel `reports/ingestion_log.csv` — 8 berkas `SUCCESS` + MD5)*
- **Poin Isi Slide:**
  - **Prinsip *Immutability* (P4):** Data mentah disimpan apa adanya di `bronze/trips/year=2024/month=01..06/` — memungkinkan *replay / reprocessing* kapan saja.
  - **Keandalan Ingestion:** Unduh streaming + *retry* 3× (*exponential backoff*), selesai dalam **38,27 detik** (berkas trip & cuaca memakai cache Bronze di Drive).
  - **Metadata Awal Audit (P4 Slide 10):** `ingestion_timestamp`, `source_system`, `file_size_mb`, `records_count` (dibaca instan dari *Parquet File Footer*), dan **`checksum_md5`**.
  - **Total Ingest:** **20.332.093 baris trip** (326,10 MB) + **265 zona CSV** + **4.368 jam cuaca JSON** (100% `SUCCESS`).
- **Catatan Bicara:**
  > "Di Bronze, kami menjaga prinsip *immutability* dan mencatat metadata audit lengkap beserta checksum MD5 di `ingestion_log.csv`. Seluruh 20,33 juta baris dihitung instan dari *Parquet File Footer* tanpa memuat file ke memori."

---

## SLIDE 6 — Fase 3: Data Contract, Validasi, & Dead Letter Queue (DLQ)
- **Presenter:** Presenter 1 · **Durasi:** ~60 detik
- **Grafik:** `reports/figures/01_data_quality_report.png`
- **Poin Isi Slide:**
  - **Transisi *Schema-on-Read* → *Schema-on-Write* (P4):** 7 aturan *Data Contract* diterapkan simultan (multi-error tag `|`).
  - **Top 3 Pelanggaran:** `invalid_trip_distance` (**365.047 / 1,80%**), `invalid_fare_or_total` (**324.332 / 1,60%**), `invalid_duration` (**247.548 / 1,22%**); plus 914 duplikat & 149 tanggal bocor.
  - **Keputusan Cerdas `passenger_count = NULL`:** **1.783.886 baris (8,77%)** ditandai `passenger_count_is_null=True` dan **dipertahankan ke Silver** agar volume permintaan tidak *underestimate*.
  - **Hasil:** **94,50% valid** (19.213.874 baris) → Silver · **5,50% tidak valid** (1.118.219 baris, 110,96 MB) → Quarantine/DLQ (`raw_data_json` tersimpan untuk audit).
- **Catatan Bicara:**
  > "Grafik ini membuktikan lebih dari 1,1 juta baris melanggar aturan bisnis — terbesar pada jarak dan tarif tidak wajar. Sebaliknya, 1,78 juta baris dengan `passenger_count` kosong sengaja dipertahankan memakai *soft-flag* supaya prediksi permintaan tidak turun semu."

---

## SLIDE 7 — Fase 4: Zona Silver, Broadcast Join, & Rekonsiliasi
- **Presenter:** Presenter 1 · **Durasi:** ~45 detik
- **Grafik:** *(Ringkasan rekonsiliasi 100% balance & partisi `year=2024/month=1..6`)*
- **Poin Isi Slide:**
  - **Standardisasi:** Tipe presisi (`INT`/`DOUBLE`/`TIMESTAMP`), `snake_case`, 8 kolom turunan (`trip_duration_min`, `avg_speed_mph`, `is_weekend`, dll.), dokumentasi waktu lokal `America/New_York` (ISO-8601).
  - **Optimasi *Broadcast Join*:** Join ke `taxi_zone_lookup` (265 baris) via `F.broadcast()` → terbukti **`BroadcastHashJoin`** pada `explain()` tanpa *shuffle* 19,2 juta baris.
  - **Penyimpanan:** Parquet (**Snappy**) + *Composite Partitioning* `year/month` → **627,80 MB** (92,7–114,6 MB/bulan).
  - **Rekonsiliasi 100% Balance:** `Bronze (20.332.093) = Silver (19.213.874) + DLQ (1.118.219)` → **selisih 0 baris**.
- **Catatan Bicara:**
  > "Rekonsiliasi lintas lapisan seimbang 100% dengan selisih tepat nol baris. Broadcast Join juga terbukti langsung pada rencana fisik Spark sehingga pengayaan nama zona tidak memicu *network shuffle*."

---

## SLIDE 8 — Fase 5: Benchmark CSV vs Parquet, DAG, & Data Skew
- **Presenter:** Presenter 1 · **Durasi:** ~70 detik
- **Grafik:** `reports/figures/02_benchmark_csv_vs_parquet.png` dan `reports/figures/03_data_skew_analysis.png`
- **Poin Isi Slide:**
  - **Benchmark Maret 2024 (3.360.012 baris, median 3× run):**
    - Ukuran Disk: CSV **666,56 MB** → Snappy **98,74 MB (6,75×)** → **Zstd 73,85 MB (9,03× lebih hemat)**.
    - Waktu `GROUP BY pu_zone`: CSV **9,6047 dtk** → Snappy **0,6825 dtk (14,07× lebih cepat)** · Zstd **0,6378 dtk (15,06×)**.
    - *Column Projection* Parquet: 2 kolom **0,509 dtk** vs 32 kolom **3,963 dtk (hemat 7,78×)**.
    - *Partition Pruning* & *Predicate Pushdown* terbukti eksplisit (`PartitionFilters`, `PushedFilters`, `ReadSchema: 1 kolom`) — query 1 bulan **0,649 dtk** vs 6 bulan **1,844 dtk (2,84× lebih cepat)**.
  - **Data Skew Ekstrem (258 zona):** `Midtown Center` (**915.176 trip**) vs median (**1.951,5 trip**) → **rasio skew 469,0×**; Top 10 zona = **37,71%** total trip.
  - **Mitigasi:** Demo **Salting 2-Tahap** (`selisih = 0`, 100% identik) + Spark **AQE**.
- **Catatan Bicara:**
  > "Bukti empiris pada slide ini menjawab pertanyaan teknis kita: Parquet-Zstd menghemat ukuran 9 kali lipat dan mempercepat agregasi sekitar 14 kali lipat dibanding CSV. Di sebelah kanan, rasio skew 469 kali membuktikan urgensi AQE dan salting di klaster produksi. Selanjutnya, Presenter 2 akan memaparkan EDA dan pemodelan MLlib."

---

## SLIDE 9 — Fase 6: Gold Layer & Analisis Eksploratif (EDA Terbaik)
- **Presenter:** Presenter 2 · **Durasi:** ~65 detik
- **Grafik:** `reports/figures/05_eda_heatmap_hour_dow.png`, `reports/figures/08_eda_weekday_vs_weekend.png`, `reports/figures/11_eda_weather_vs_demand.png`
- **Poin Isi Slide:**
  - **Gold `demand_hourly`:** Top 50 zona × 4.368 jam lengkap = **218.400 baris** (**2,94 MB Parquet-Zstd**; 2,32% baris bernilai `0` agar model belajar jam sepi).
  - **3 Temuan EDA Utama (dari 8 grafik di notebook):**
    1. *Temporal:* Puncak **Kamis 18:00** (**9.134 trip/jam**), tersepi Selasa 03:00 (168 trip/jam); *weekend* jauh lebih ramai pada dini hari 00:00–02:00.
    2. *Spasial & Tarif:* Manhattan **89,94%**, Queens **8,58%** (JFK/LGA); median jarak hanya **1,80 mil** (12,63 menit); tarif tertinggi pukul 05:00 (**USD 26,39** — diduga rute bandara).
    3. *Cuaca (Open-Meteo JSON):* Suhu berkorelasi positif lemah (**$r = 0{,}294$**; 2,85k saat $<0^\circ\text{C}$ → 6,08k saat $>30^\circ\text{C}$); hujan lebat rata-rata **5,21k trip/jam** (vs 4,16k cerah), tetapi korelasi hujan sangat lemah ($r = 0{,}051$) dan sampel hujan lebat hanya 27 jam → **korelasi, bukan sebab-akibat**.
- **Catatan Bicara:**
  > "Melengkapi grid jam dengan angka nol sangat krusial di Gold agar model juga mempelajari jam sepi. Grafik cuaca menunjukkan nilai tambah integrasi JSON Open-Meteo: permintaan cenderung lebih tinggi pada suhu hangat. Namun kami berhati-hati, ini korelasi dan bukan bukti sebab-akibat, karena suhu hangat juga bertepatan dengan musim yang memang ramai."

---

## SLIDE 10 — Fase 7: Feature Engineering Bebas Leakage & Split Waktu
- **Presenter:** Presenter 2 · **Durasi:** ~55 detik
- **Grafik:** *(Diagram timeline split kronologis: Jan–Apr 136,8k Train | Mei 37,2k Val | Jun 36,0k Test + ilustrasi `rowsBetween(-N, -1)`)*
- **Poin Isi Slide:**
  - **25 Fitur (Spark `Window`, 0 NULL, `gold/features/` = 5,38 MB Zstd):**
    - Kalender & 14 Hari Libur US/NY (`hour`, `dow`, `is_weekend`, `is_holiday`, siklikal `sin/cos`).
    - *Lag*: `lag_1h`, `lag_2h`, `lag_3h`, `lag_24h`, `lag_168h`.
    - *Rolling* masa lalu: `rolling_mean_3h`, `rolling_mean_24h`, `rolling_std_24h` (**`rowsBetween(-N, -1)`**).
    - Cuaca (`temp_c`, `precipitation_mm`, `windspeed_kmh`, `is_raining`) + *Target Encoding* khusus Train (`zone_mean`, `zone_hour_mean`, `zone_dow_mean`) + `pu_borough_idx`.
  - **Anti *Data Leakage*:** Split kronologis (bukan *random split*), 168 jam awal dibuang, *target encoding* hanya dihitung dari Jan–Apr; kolom `month` tidak dipakai sebagai fitur karena bulan 5–6 tidak pernah muncul di Train.
  - **Metrik:** RMSE, MAE, $R^2$, **WAPE & sMAPE** (MAPE klasik rusak oleh 5.057 baris bernilai `0`).
- **Catatan Bicara:**
  > "Poin terpenting pada pemodelan deret waktu adalah mencegah *data leakage*. Seluruh rolling window berhenti di `-1`, target encoding eksklusif dihitung dari Jan–Apr, dan evaluasi final menggunakan Juni yang belum pernah disentuh model."

---

## SLIDE 11 — Fase 7: Hasil Model Spark MLlib vs Baseline
- **Presenter:** Presenter 2 · **Durasi:** ~60 detik
- **Grafik:** `reports/figures/12_model_comparison.png`
- **Poin Isi Slide:**
  - **Perbandingan pada Test Set (Juni 2024 — 36.000 observasi):**
    - **`RandomForestRegressor` (60 trees, depth 10) — TERBAIK:** RMSE **22,20** · MAE **13,31** · **$R^2$ 0,9426** · WAPE **15,01%**
    - `GBTRegressor` (depth 7, step 0,08, iter 40): RMSE **23,40** · MAE **14,08** · $R^2$ **0,9362** · WAPE **15,89%**
    - `LinearRegression` (`regParam=0.5`): RMSE **23,41** · MAE **14,43** · $R^2$ **0,9361** · WAPE **16,28%**
    - Baseline 2 — Seasonal Naive (`lag_168h`): RMSE **32,67** · $R^2$ 0,8756 · WAPE **21,12%**
    - Baseline 1 — Naive (`lag_1h`): RMSE **34,17** · $R^2$ 0,8639 · WAPE **24,02%**
  - **Capaian:** Seluruh model MLlib unggul jauh; **`RandomForestRegressor` memangkas error RMSE sebesar 32,06%** terhadap Seasonal Naive!
- **Catatan Bicara:**
  > "Menarik secara ilmiah: walaupun awalnya kami memperkirakan GBT terbaik, hasil eksperimen objektif pada Validation dan Test menunjukkan `RandomForestRegressor` (depth 10, 60 pohon) sedikit lebih unggul dari GBT dan mengalahkan Seasonal Naive sebesar 32,06%."

---

## SLIDE 12 — Aktual vs Prediksi, Feature Importance, & Error Analysis
- **Presenter:** Presenter 2 · **Durasi:** ~65 detik
- **Grafik:** `reports/figures/14_actual_vs_pred_3zones.png`, `reports/figures/13_feature_importance.png`, `reports/figures/15_error_analysis_hour_borough.png`
- **Poin Isi Slide:**
  - **Aktual vs Prediksi (3–9 Juni 2024):** MAE zona Sangat Ramai (`Midtown Center`) **27,31**, Sedang (`Flatiron`) **11,85**, dan Sepi (`Central Harlem`) **4,33** trip/jam. Pada **Senin 3 Juni**, Seasonal Naive jauh di bawah aktual karena 7 hari sebelumnya libur *Memorial Day*; RF juga masih di bawah aktual, tetapi lebih dekat.
  - **Top 4 Feature Importance (>86% kontribusi):** `lag_168h` (**43,03%**), `lag_1h` (**22,70%**), `zone_hour_mean_train` (**13,14%**), `lag_24h` (**7,41%**).
  - **Kapan Model Paling Salah?** RMSE tertinggi pukul **23:00** (32,09), WAPE tertinggi pukul **04:00** (30,95%); **Queens** (JFK/LGA, WAPE 18,41%) lebih sulit dari **Manhattan** (14,70%), diduga karena jadwal pesawat; 5 error terbesar semuanya *under-prediction* saat lonjakan mendadak, yaitu dini hari akhir pekan di kawasan Village (1–2 Juni, 01:00) dan bandara (JFK 27 Juni 01:00: aktual 335 vs prediksi 74,28).
- **Catatan Bicara:**
  > "Grafik aktual vs prediksi memperlihatkan keunggulan ML: tanggal 3 Juni Seasonal Naive tertipu libur *Memorial Day*, sedangkan model kita lebih dekat ke nilai aktual karena juga memakai data 1 jam terakhir. Kami juga jujur soal kelemahan: error terbesar terjadi saat lonjakan mendadak di dini hari akhir pekan dan di bandara, sehingga jadwal penerbangan dan data event menjadi arah perbaikan fitur ke depan."

---

## SLIDE 13 — Fase 8: Insight Bisnis & Rekomendasi Alokasi Armada
- **Presenter:** Presenter 2 · **Durasi:** ~55 detik
- **Grafik:** `reports/figures/16_fleet_allocation_recommendation.png`
- **Poin Isi Slide:**
  - **Simulasi *Serving* Jam Sibuk (`2024-06-07 18:00:00`):** Total prediksi Top 50 zona = **8.016,5 trip/jam**. Simulasi **500 unit taksi** (450 dialokasikan proporsional + **50 unit / 10% cadangan dinamis** untuk meredam WAPE 15,01%).
  - **Top 5 Zona Prioritas Jam Berikutnya:**
    1. **Midtown Center** (Manhattan) — pred **455,5** (aktual 482) → **26 unit** (5,68%)
    2. **Upper East Side North** (Manhattan) — pred **438,6** (aktual 418) → **25 unit** (5,47%)
    3. **Upper East Side South** (Manhattan) — pred **438,3** (aktual 375) → **25 unit** (5,47%)
    4. **Midtown East** (Manhattan) — pred **285,1** (aktual 272) → **16 unit** (3,56%)
    5. **Murray Hill** (Manhattan) — pred **274,0** (aktual 313) → **15 unit** (3,42%)
  - **Dampak Bisnis:** Penempatan armada 30–60 menit sebelum puncak mengurangi waktu tunggu penumpang & *idle time*.
- **Catatan Bicara:**
  > "Ini cara kami menerjemahkan dimensi *Value* Big Data menjadi keputusan konkret: prediksi model — misalnya Midtown Center 455 vs aktual 482 — langsung dikonversi menjadi jumlah unit armada per zona. Karena prediksi tidak selalu tepat, seperti di Upper East Side South, kami siapkan buffer cadangan 10%."

---

## SLIDE 14 — Demo Delta Lake Time Travel, Tata Kelola, & Pengembangan
- **Presenter:** Presenter 2 · **Durasi:** ~60 detik
- **Grafik:** *(Cuplikan output `DESCRIBE HISTORY` & tabel ringkas Kebijakan Retensi)*
- **Poin Isi Slide:**
  - **Demo Delta Lake Nyata (P4):** ACID `UPDATE` pada `Battery Park City` (`2024-01-01 00:00`): v0 = **`14` trip** (3,15 MB) → v1 = **`19` trip** (3,66 MB, **+0,52 MB**). `DESCRIBE HISTORY` tercatat lengkap & `versionAsOf=0` kembali **`14`** utuh!
  - **Mitigasi *Storage Bloat* (P4 Slide 25):** Penjadwalan **`VACUUM RETAIN 168 HOURS`** + kebijakan retensi bertingkat (Bronze 1–5 thn, DLQ 30–90 hari, Silver 2–3 thn, Gold 3–5 thn).
  - **Keterbatasan:** Hanya Yellow Taxi, 6 bulan, tanpa jadwal pesawat/event, serta *mount* FUSE Google Drive tidak andal untuk keluaran Spark (diatasi dengan disk lokal Colab; di produksi disarankan S3/GCS).
  - **Roadmap Produksi:** **Kafka + Spark Structured Streaming** (*Speed Layer* / Kappa) + **Airflow** + Cloud Object Storage (*S3/GCS*).
- **Catatan Bicara:**
  > "Kami membuktikan fitur Lakehouse secara langsung lewat Delta Lake: satu update menaikkan ukuran 0,52 MB karena file lama dipertahankan untuk *Time Travel*. Karena itu, `VACUUM` dan kebijakan retensi wajib dijadwalkan agar biaya storage tidak membengkak."

---

## SLIDE 15 — Kesimpulan & Tanya Jawab
- **Presenter:** Presenter 1 & Presenter 2 · **Durasi:** ~45 detik
- **Grafik:** *(Ringkasan 3 kartu capaian utama: Data Engineering · Predictive ML · Business Value)*
- **Poin Isi Slide:**
  1. **Pipeline Medallion End-to-End:** **20,33 juta baris** diolah dengan rekonsiliasi **100% balance** (`selisih = 0`), tuntas dalam **20,50 menit** di Colab gratis (≤ 45 menit).
  2. **Efisiensi Storage & Compute:** Parquet-Zstd **9,03× lebih hemat** & Parquet-Snappy **14,07× lebih cepat** dibanding CSV, diperkuat *column projection* (7,78×), *partition pruning* (2,84×), *broadcast join*, dan Delta Lake Time Travel.
  3. **Predictive Analytics (MLlib):** **`RandomForestRegressor`** mencapai **RMSE 22,20**, **$R^2$ 0,9426**, **WAPE 15,01%** — **mengalahkan Seasonal Naive 32,06%** dan siap dipakai untuk alokasi armada.
  - **Terima kasih — Silakan ajukan pertanyaan.**
- **Catatan Bicara:**
  > "Seluruh rumusan masalah terjawab dengan bukti empiris yang *reproducible* di Google Colab. Terima kasih atas perhatiannya, kami persilakan Bapak/Ibu dosen dan rekan-rekan apabila ada pertanyaan."

---

# DAFTAR 10 PREDIKSI PERTANYAAN DOSEN & JAWABAN SINGKAT

### 1. "Kenapa proyek ini pakai PySpark dan bukan Pandas saja?"
**Jawaban:** Dataset 6 bulan NYC TLC berjumlah **20,33 juta baris** (setara ±4 GB bila dibuka dalam bentuk CSV/objek di memori — 1 bulan CSV saja 666,56 MB). Pandas bekerja *single-thread* dan memuat seluruh data ke RAM satu mesin sehingga cepat *Out-of-Memory* saat melakukan deduplikasi *window*, *join*, dan agregasi. PySpark memproses secara *lazy* melalui DAG, Catalyst Optimizer, partisi paralel lintas *core*, dan *spill-to-disk* aman — sekaligus langsung siap *scale-out* ke klaster multi-node tanpa mengubah kode.

### 2. "Apa bedanya *Partitioning* dan *Bucketing*? Kenapa kalian pakai `partitionBy('year', 'month')` dan bukan `partitionBy('pu_location_id')`?"
**Jawaban:** **Partitioning** (P4 Slide 17–18) memecah berkas ke hierarki folder fisik dan ideal untuk kolom **kardinalitas rendah** (`year/month`, hanya 6 folder) agar terjadi *partition pruning* tanpa menimbulkan *small file problem*. Jika mempartisi berdasarkan `pu_location_id` (258 zona × 6 bulan ≈ 1.548 folder), metadata *overhead* dan jumlah berkas kecil akan membengkak. Kolom **kardinalitas tinggi** seperti `pu_location_id` lebih tepat menggunakan **Bucketing** (`Hash(pu_location_id) mod N`) di dalam partisi bulan.

### 3. "Kenapa pembagian data ML harus berdasarkan waktu (*time-based split*), bukan *random split* 80/20?"
**Jawaban:** Karena permintaan taksi adalah **deret waktu (*time series*)** berautokorelasi tinggi (`lag_168h` menyumbang 43,03% dan `lag_1h` 22,70% *feature importance*). *Random split* memicu ***temporal data leakage*** karena model dapat melihat jam $t+1$ (masa depan) untuk menebak jam $t$, menghasilkan skor tinggi yang palsu. Dengan split kronologis (Train Jan–Apr, Val Mei, Test Juni), `rowsBetween(-N, -1)`, dan *target encoding* khusus Train, skor **$R^2 = 0{,}9426$** dan penurunan RMSE **32,06%** benar-benar mencerminkan kinerja produksi.

### 4. "Di mana posisi proyek kalian dalam Arsitektur Lambda atau Kappa? Kenapa tidak langsung pakai Kafka?"
**Jawaban:** Proyek ini menempati posisi **Batch Layer** (dan *Serving Layer* batch) dalam **Arsitektur Lambda** (P2 Slide 16–18). Kami sengaja tidak memasang Kafka/Airflow untuk **menghindari *over-engineering*** (P1 Slide 20) karena dataset NYC TLC dirilis periodik bulanan. Jika di produksi aplikasi menerima aliran GPS/order setiap detik, barulah Kafka + Spark Structured Streaming ditambahkan sebagai *Speed Layer* (Lambda) atau menyatukan jalur lewat *event log replay* (Kappa).

### 5. "Kenapa `RandomForestRegressor` justru mengalahkan `GBTRegressor`, padahal biasanya GBT lebih kuat?"
**Jawaban:** Pada eksperimen kami, `RandomForestRegressor(trees=60, depth=10)` mencatat Val RMSE **22,17** dan Test RMSE **22,20** ($R^2 = 0{,}9426$), sedikit mengungguli `GBTRegressor(depth=7, step=0.08, iter=40)` dengan Val RMSE **22,51** dan Test RMSE **23,40** ($R^2 = 0{,}9362$). Penyebab yang paling mungkin adalah keterbatasan ruang tuning ringan di 2 vCPU Colab (`maxIter=40`, `maxDepth=7` untuk GBT agar selesai < 45 menit), sedangkan RF dengan `maxDepth=10` lebih leluasa memisahkan interaksi zona×jam×lag yang tajam sambil menekan varians lewat rata-rata 60 pohon. Jika *budget* komputasi diperbesar (mis. GBT 150–300 iterasi di klaster), GBT berpotensi menyusul.

### 6. "Kenapa baris yang `passenger_count`-nya `NULL` tidak dibuang ke Quarantine (DLQ), padahal kolom lain yang null dibuang?"
**Jawaban:** Audit kualitas data kami membuktikan terdapat **1.783.886 baris valid (8,77% dari total Bronze)** — bahkan mencapai ~10–11% di Maret–Juni 2024 — yang tidak melaporkan `passenger_count` (`NULL`). Karena target prediktif kita adalah **jumlah perjalanan (`trip_count`)**, membuang hampir 9% perjalanan sah akan memicu bias *underestimation* parah. Maka kami menerapkan *soft-flag* (`passenger_count_is_null=True`), sementara nilai tak valid seperti 0 atau >6 (221.273 baris) tetap masuk Quarantine/DLQ.

### 7. "Apa yang membuat Parquet bisa 9× lebih kecil dan sekitar 14× lebih cepat dari CSV di benchmark kalian?"
**Jawaban:** Tiga mekanisme inti Parquet (P3 Slide 12 & P4 Slide 15–16): (1) **Penyimpanan Kolumnar + Encoding homogen** (*Dictionary Encoding*, *RLE*, *Bit Packing*) diikuti kompresi blok **Zstd** (666,56 MB CSV → 73,85 MB = **9,03× hemat**); (2) **Column Projection** — query hanya membaca 2 kolom relevan (0,509 dtk vs 3,963 dtk untuk 32 kolom = **7,78× lebih cepat**); dan (3) **Predicate Pushdown** memanfaatkan statistik *min/max* pada *File Footer* untuk melewati *Row Group* yang tidak cocok dengan klausa `WHERE`.

### 8. "Kalian pakai WAPE (15,01%) dan sMAPE (25,80%) — kenapa tidak pakai MAPE saja?"
**Jawaban:** Karena di Gold Layer kita melengkapi grid waktu sehingga terdapat **5.057 baris (2,32%)** jam sepi dengan `trip_count = 0`. Pada MAPE klasik ($\frac{1}{n}\sum |y-\hat{y}|/y$), nilai $y=0$ menyebabkan pembagian dengan nol ($\infty$). **WAPE** ($\sum |y-\hat{y}| / \sum |y|$) tidak pernah membagi dengan nol dan langsung menginformasikan bahwa total kesalahan prediksi setara **15,01%** dari total volume permintaan aktual.

### 9. "Apa dampak *Data Skew* pada Spark dan bagaimana cara menanganinya?"
**Jawaban:** Analisis kami pada 258 zona menunjukkan **rasio skew 469,0×** (`Midtown Center` 915.176 trip vs median 1.951,5 trip; Top 10 zona = 37,71% seluruh trip). Pada klaster multi-node, saat terjadi *shuffle* (`Exchange hashpartitioning`), *executor* yang menangani zona panas menjadi *straggler* atau *Out-of-Memory*. Mitigasinya adalah mengaktifkan **Adaptive Query Execution (AQE)** (`skewJoin.enabled=true`) dan teknik **Salting 2-Tahap** yang telah kami buktikan memberi hasil agregasi 100% identik (`selisih = 0`).

### 10. "Di Pertemuan 4 dibahas fitur *Time Travel* Delta Lake bisa melipatgandakan tagihan storage dan memperlambat metadata. Bagaimana buktinya di proyek kalian dan apa solusinya?"
**Jawaban:** Di demo Fase 8 kami, hanya dengan **1 transaksi `UPDATE`** pada 1 baris `Battery Park City`, ukuran folder `gold/demand_hourly_delta` langsung naik dari **3,15 MB → 3,66 MB (+0,52 MB atau ±16%)** karena mekanisme *copy-on-write* mempertahankan berkas Parquet versi lama agar `versionAsOf=0` tetap terbaca. Solusi produksinya adalah menetapkan **Kebijakan Retensi** serta menjadwalkan **`VACUUM delta.`path` RETAIN 168 HOURS`** (menghapus fisik berkas usang > 7 hari) dan `delta.logRetentionDuration` bersama *log checkpointing* berkala agar biaya storage dan performa metadata `_delta_log` tetap terkendali.
