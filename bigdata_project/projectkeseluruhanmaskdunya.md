# Penjelasan Santai & Lengkap: Sebenarnya Proyek Big Data Saya Ini Ngapain Sih?

Dokumen ini dibuat khusus agar kamu **paham 100% luar-dalam** maksud proyek akhirmu — mulai dari kenapa tidak bikin website/aplikasi, datanya isinya apa, datanya diapakan dari awal sampai akhir, arti tiap folder di `bigdata_project/`, sampai cara menjelaskan ke dosen dengan bahasa yang enak dipahami.

---

## 1. Kenapa Proyek Ini TIDAK Membuat Website atau Aplikasi?

Kalau biasanya tugas kuliah Informatika bikin website (Laravel/React) atau aplikasi Android/Flutter, di mata kuliah **Analisis Big Data** produk utamanya **bukan tampilan UI website**, melainkan **"otak pengolahan data & mesin prediksinya" (*Data Pipeline + Data Lakehouse + Machine Learning Model*)**.

**Analogi gampang (Gojek / Grab / Uber):**
- Yang dilihat penumpang/driver di HP itu **Frontend / Aplikasi** (peta warna merah/oranye daerah ramai).
- Tapi dari mana aplikasi tahu jam 18:00 nanti daerah Midtown Center bakal butuh 26 mobil dan Upper East Side butuh 25 mobil? Jawabannya dari **Pipeline Big Data + Model ML di belakang layar (*backend data platform*)** yang setiap hari mengolah puluhan juta riwayat perjalanan!
- **Nah, proyek akhirmu adalah membangun "otak di belakang layar" itu dari nol.**

Selain itu, ketentuan resmi dosen memang meminta:
> *"Buatlah simulasi Big Data untuk melakukan analisis (pilih salah satu: Deskriptif / Diagnostik / **Prediktif** / Preskriptif / **ML**), tools bebas (**Colab** atau Local Stack), dipresentasikan di kelas, laporan dikirim saat UAS."*

Jadi tidak membuat website bukan kekurangan — justru **100% tepat sasaran** untuk bidang *Data Engineering* & *Data Science* (kalau malah bikin website CRUD sederhana dengan database kecil, itu bukan Big Data).

---

## 2. Inti Proyekmu dalam 1 Paragraf Sederhana

> Kamu berperan sebagai tim **Data Engineer + Data Scientist** di perusahaan taksi Kota New York. Kamu punya data **20,33 juta riwayat perjalanan taksi** selama 6 bulan (Januari–Juni 2024) yang masih kotor dan campur aduk. Kamu membangun **pabrik pengolahan data otomatis** pakai **Apache Spark (PySpark)** untuk:
> 1. Menyimpan data mentah dengan aman (**Bronze**),
> 2. Menyaring data yang rusak/ngawur ke ruang karantina (**Quarantine/DLQ**) dan membersihkan data yang benar (**Silver**),
> 3. Membuktikan secara ilmiah kenapa format file Big Data (**Parquet**) jauh lebih unggul dari **CSV**,
> 4. Merangkum 19 juta perjalanan jadi tabel ringkas per zona per jam (**Gold**) + menggabungkannya dengan data **cuaca** dan **hari libur**,
> 5. Melatih **AI / Machine Learning (Spark MLlib)** untuk **meramalkan berapa banyak orang yang akan naik taksi di tiap wilayah 1 jam ke depan**, lalu mengubah tebakan itu menjadi **saran penyebaran 500 unit mobil taksi**.

---

## 3. Datanya Itu Apa Saja Sih? (4 Bahan Mentah Kita)

Biar terbayang isi datanya secara nyata, ini 4 sumber data yang kamu unduh otomatis di Colab:

### A. Data Utama: Perjalanan Taksi Kuning New York (NYC TLC Yellow Taxi)
- **Isinya:** Catatan argometer setiap kali penumpang naik & turun taksi selama **6 bulan (Januari–Juni 2024)**.
- **Jumlahnya:** **20.332.093 baris** (20,3 juta kali orang naik taksi!).
- **Bentuk 1 baris data itu kira-kira begini:**
  - *Naik jam berapa:* `2024-05-01 00:01:50`
  - *Turun jam berapa:* `2024-05-01 00:28:39`
  - *Naik di zona mana (ID):* `132` *(ternyata ini Bandara JFK)*
  - *Turun di zona mana (ID):* `76`
  - *Jumlah penumpang:* `1` orang *(kadang kosong/NULL)*
  - *Jarak tempuh:* `15.2` mil
  - *Tarif dasar:* `59.0` USD · *Total bayar:* `70.0` USD
- **Format aslinya:** 6 file **Parquet** (1 file per bulan, total **326,10 MB**).

### B. Data Pendukung 1: Kamus Nama Wilayah (`taxi_zone_lookup.csv`)
- **Isinya:** Daftar **265 kode zona** di New York. Karena di data utama lokasinya cuma angka seperti `132` atau `161`, file **CSV** ini berfungsi menerjemahkan:
  - `161` → `Manhattan` — `Midtown Center`
  - `132` → `Queens` — `JFK Airport`
  - `264` / `265` → `Unknown` *(wilayah tidak jelas)*

### C. Data Pendukung 2: Cuaca New York per Jam (`nyc_weather_hourly_2024.json`)
- **Isinya:** Data historis cuaca Kota New York setiap jam dari 1 Jan s.d. 30 Jun 2024 (**4.368 jam**) yang diambil dari **Open-Meteo API** dalam format **JSON**: suhu (°C), curah hujan (mm), salju (cm), kecepatan angin (km/jam).
- **Kenapa diambil?**
  1. Secara logika bisnis: kalau hujan deras atau dingin membeku, perilaku orang naik taksi pasti berubah!
  2. Secara teori Big Data (Pertemuan 1): menggabungkan **Parquet + CSV + JSON** membuktikan nyata dimensi **Variety** (keberagaman format data).

### D. Data Pendukung 3: Kalender Hari Libur New York 2024
- **Isinya:** **14 hari libur resmi AS / New York** (seperti Tahun Baru, *Memorial Day* 27 Mei, *Juneteenth* 19 Juni) dari library Python `holidays`. Karena pas hari libur, kawasan perkantoran sepi tapi tempat wisata ramai.

---

## 4. Alur Lengkap: Datanya "Diapakan" dari Awal Sampai Akhir?

Bayangkan seluruh proyekmu seperti **pabrik pengolahan air minum** (arsitektur **Medallion** dari Pertemuan 4): air sungai mentah (**Bronze**) → disaring sampahnya (**Quarantine/DLQ**) jadi air bersih (**Silver**) → dikemas siap minum & dijual (**Gold & Serving/ML**).

### FASE 1 — Menyiapkan Mesin Pabrik (Setup PySpark & Delta Lake)
- Di Colab (RAM ≈12 GB, 2 core CPU), kita pasang Java 17 + **Apache Spark 3.5.10** + **Delta Lake**.
- **Kenapa tidak pakai Excel atau Pandas biasa?** Excel mentok 1 juta baris (data kita 20,3 juta!). Pandas memuat semua ke RAM satu mesin dan gampang *crash* (*Out-of-Memory*). Spark memecah data menjadi potongan kecil (*partisi*) lalu memprosesnya paralel.
- **Catatan penyimpanan:** keluaran Spark ditulis ke disk lokal Colab (`/content/bigdata_work`), bukan langsung ke Google Drive, karena di run sebelumnya Drive sempat merusak 4 file Silver jadi 0 byte. Di akhir, hasil penting (Gold & model) disalin balik ke Drive.
- Waktu eksekusi nyata di Colabmu: **1,38 menit**.

### FASE 2 — Mengisi Gudang Mentah (Zona **Bronze** — *Immutable*)
- Kode mengunduh semua 6 bulan Parquet + CSV zona + JSON cuaca otomatis (dengan sistem *retry* 3× kalau internet sempat putus).
- **Aturan penting Bronze (*Immutability*):** Data mentah disimpan **apa adanya, tidak boleh diubah-ubah**. Tujuannya kalau suatu hari rumus pembersihan kita berubah, kita bisa memproses ulang (*replay*) dari bahan mentah ini.
- Setiap file dicatat di buku log `reports/ingestion_log.csv` lengkap dengan ukuran, jumlah baris, dan **"sidik jari file" (`checksum_md5`)** untuk memastikan file tidak korup saat diunduh.
- **Hasil nyata:** **20.332.093 baris** trip (326,10 MB) + 265 zona + 4.368 jam cuaca, 100% `SUCCESS` dalam **0,64 menit**.

### FASE 3 — Pemeriksaan Kualitas & Ruang Karantina (**Data Contract + Dead Letter Queue / DLQ**)
Data dunia nyata itu **kotor** (dimensi **Veracity**). Di Fase 3, kita pasang 7 aturan ketat (*Data Contract*). Setiap baris dari 20,33 juta transaksi diperiksa:
1. Tanggalnya jangan "bocor" ke tahun/bulan lain (misal file Maret kok ada tanggal tahun 2009?) → ketemu **149 baris**.
2. Durasi perjalanan harus masuk akal: **1 menit s.d. 4 jam** (jangan turun lebih cepat dari naik!) → ketemu **247.548 baris** salah.
3. Jarak harus **> 0 dan ≤ 100 mil** (jangan jarak 0 mil tapi ada tarif) → ketemu **365.047 baris** salah *(error terbanyak!)*.
4. Tarif harus **> 0 dan ≤ 500 USD** dan total bayar ≥ tarif (jangan tarif minus seperti `-8.6 USD`!) → ketemu **324.332 baris** salah.
5. Jumlah penumpang harus **1–6 orang** → ketemu **221.273 baris** salah (mis. 0 atau 9 orang).
   - **Trik cerdas kita:** Ternyata ada **1.783.886 baris (8,77%)** yang `passenger_count`-nya **kosong (`NULL`)**, padahal tarif, jarak, dan lokasinya 100% normal! Karena kita mau meramalkan **jumlah perjalanan taksi** (bukan jumlah kepala penumpang), baris ini **TIDAK kita buang** — kita cuma kasih tanda bendera `passenger_count_is_null = True`. Kalau dibuang, tebakan permintaan kita bakal meleset turun hampir 9%!
6. Lokasi naik & turun harus terdaftar dan bukan zona `Unknown` (264/265) → ketemu **208.872 baris** salah.
7. Tidak boleh ada baris **duplikat persis** → ketemu **914 baris** dobel.

- **Yang salah diapakan?** Tidak dihapus begitu saja! Semuanya dipindahkan ke ruang karantina **`quarantine/trips/` (Dead Letter Queue / DLQ)** lengkap dengan label alasannya (`error_type`) supaya tim engineer bisa menyelidiki nanti.
- **Hasil nyata:** **19.213.874 baris valid (94,50%)** dan **1.118.219 baris masuk Karantina/DLQ (5,50%)**. Grafik hasilnya ada di `reports/figures/01_data_quality_report.png`.

### FASE 4 — Gudang Bersih (Zona **Silver**)
- 19,21 juta baris yang lolos tadi dirapikan:
  - Semua nama kolom diseragamkan jadi huruf kecil rapi (`snake_case`).
  - Dihitung kolom baru: tanggal, jam (0–23), hari dalam seminggu, apakah akhir pekan (`is_weekend`), durasi dalam menit, dan kecepatan rata-rata (mph).
  - Digabungkan (*join*) dengan kamus wilayah (`taxi_zone_lookup.csv`) sehingga angka `161` kini punya nama `Manhattan — Midtown Center`.
  - **Teknik Optimasi (*Broadcast Join*):** Karena kamus wilayah ukurannya super kecil (cuma 265 baris / 12 KB), kita pakai `F.broadcast()` — artinya kamus kecil itu disalin ke tiap prosesor, bukan data 19 juta barisnya yang dipindah-pindah lewat jaringan!
  - Disimpan dalam format **Parquet (kompresi Snappy)** dan dipecah ke folder per bulan (`year=2024/month=1` s.d. `month=6`, total 627,80 MB).
- **Cek Akuntansi Data (Rekonsiliasi):**
  - `Bronze (20.332.093) = Silver (19.213.874) + Quarantine (1.118.219)` → **selisih 0 baris (100% pas tidak ada 1 baris pun hilang misterius!)**.

### FASE 5 — Uji Tanding Teknis (**Benchmark CSV vs Parquet & Analisis Data Skew**)
Ini bagian yang bikin dosen Big Data senyum karena membuktikan teori kelas dengan angka nyata pada data Maret 2024 (**3,36 juta baris**):
1. **Ukuran File di Disk:**
   - Disimpan sebagai **CSV biasa:** **666,56 MB**
   - Disimpan sebagai **Parquet + Snappy:** **98,74 MB** (**6,75× lebih hemat**)
   - Disimpan sebagai **Parquet + Zstd:** **73,85 MB** (**9,03× lebih hemat!**)
2. **Kecepatan Query (`GROUP BY` per zona, diulang 3× diambil median):**
   - Baca dari **CSV:** **9,60 detik**
   - Baca dari **Parquet (Snappy):** **0,68 detik** (**14,07× lebih cepat!**)
   - Baca dari **Parquet (Zstd):** **0,64 detik** (**15,06× lebih cepat!**)
3. **Kenapa Parquet secepat itu?**
   - ***Column Projection*:** Saat query cuma butuh 2 kolom dari 32 kolom, Parquet cuma membaca 2 kolom itu (**0,51 detik** vs baca semua 32 kolom **3,96 detik** → **7,78× lebih cepat**). CSV tetap harus baca teks seluruh baris!
   - ***Partition Pruning*:** Saat kita minta data bulan Maret saja (`WHERE month = 3`), Spark cuma membuka folder `month=3` dan sama sekali tidak melirik folder bulan 1, 2, 4, 5, 6! Hasilnya: query 1 bulan **0,65 detik** vs 6 bulan **1,84 detik** (**2,84× lebih cepat**).
4. **Analisis *Data Skew* (Ketimpangan Beban):**
   - Dari 258 zona di NYC, **Midtown Center** punya **915.176 perjalanan**, sedangkan nilai tengah (median) zona cuma **1.951,5 perjalanan** → ketimpangan **469,0× lipat!**
   - Di server besar, ketimpangan ini bikin 1 mesin kewalahan sendirian (*straggler*). Kita demokan teknik **Salting** (memecah kunci zona ramai menjadi 8 potongan acak) dan membuktikan hasilnya 100% sama (`selisih = 0`).

### FASE 6 — Etalase Data Siap Analisis (**Zona Gold** + 8 Grafik EDA)
Data Silver (19,2 juta baris = 1 baris per perjalanan) terlalu mentah untuk dipakai meramal jumlah permintaan per jam. Maka kita olah menjadi tabel **Gold (`demand_hourly`)**:
- **Bentuk tabel Gold:** 1 baris = **1 Zona pada 1 Jam tertentu** → isinya `trip_count` (berapa banyak orang naik taksi di zona itu pada jam itu!), rata-rata tarif, rata-rata jarak, ditambah data cuaca (suhu & hujan).
- **Fokus Top 50 Zona Terpadat:** Dari 258 zona, Top 50 zona saja sudah mencakup **95,93% seluruh perjalanan taksi NYC**! Zona pinggiran yang hampir selalu 0 trip tidak dimasukkan agar AI tidak bingung.
- **Melengkapi Jam Kosong (`trip_count = 0`):** Kita buat grid lengkap **50 zona × 4.368 jam = 218.400 baris persis** (ukurannya mengecil drastis jadi cuma **2,94 MB**!). Kalau di suatu zona jam 03:00 pagi tidak ada 1 pun penumpang, tetap kita tulis `0` supaya AI juga belajar mengenali jam sepi.
- **8 Grafik Eksplorasi (EDA — `04_*.png` s.d. `11_*.png`)** menemukan fakta menarik:
  - Rata-rata ada **105.571 perjalanan/hari** (paling ramai 16 Mei: 136.873 trip; paling sepi 7 Jan: 63.567 trip).
  - Jam paling ramai: **Kamis jam 18:00** (9.134 trip/jam); paling sepi: **Selasa jam 03:00** (168 trip/jam).
  - **Manhattan** menguasai **89,94%** pasar, diikuti **Queens 8,58%** (karena ada Bandara JFK & LaGuardia).
  - Mayoritas trip pendek dalam kota (median jarak cuma **1,80 mil** / **12,63 menit**), tapi jam **05:00 subuh** tarif rata-rata paling mahal (**USD 26,39**) karena banyak yang pergi ke bandara.
  - **Efek Cuaca:** Saat suhu lebih hangat, permintaan cenderung lebih ramai ($r = 0{,}294$, korelasi lemah). Saat **hujan lebat (>5 mm)** rata-ratanya **5,21 ribu/jam** (dibanding cerah 4,16 ribu/jam), tapi jam hujan lebat cuma 27 jam dan korelasi hujan sangat lemah ($r = 0{,}051$). Jadi bilangnya ke dosen: **"ada hubungan (korelasi), tapi belum terbukti sebab-akibat"**.

### FASE 7 — Otak Prediksi (**Machine Learning dengan Spark MLlib** — FOKUS UTAMA!)
Sekarang kita ajari komputer untuk menebak: **"Jam $t$ nanti, kira-kira berapa banyak penumpang yang akan naik taksi di Zona X?"**

1. **Bikin 25 Petunjuk (*Features*) untuk AI — Tanpa "Nyontek Masa Depan":**
   - *Petunjuk Waktu:* Jam berapa, hari apa, *weekend* atau bukan, apakah hari libur nasional? *(Bulan sengaja tidak dipakai, karena AI cuma belajar bulan Jan–Apr, jadi angka bulan 5 dan 6 tidak pernah dia lihat.)*
   - *Petunjuk Masa Lalu (Lag):* Berapa permintaan **1 jam lalu** (`lag_1h`), 2 jam lalu, 3 jam lalu, **kemarin di jam yang sama** (`lag_24h`), dan **minggu lalu di hari & jam yang sama** (`lag_168h`)?
   - *Rata-rata Tren (Rolling):* Rata-rata 3 jam & 24 jam terakhir — dihitung ketat pakai `rowsBetween(-N, -1)` supaya **tidak pernah mengintip jam sekarang atau masa depan** (*zero data leakage*).
   - *Petunjuk Cuaca & Karakter Wilayah:* Suhu, hujan, angin + rata-rata historis tiap zona (dihitung **hanya dari data latih Jan–Apr**).

2. **Pembagian Data Ujian (Berbasis Waktu, Bukan Acak!):**
   - **Data Belajar (*Train*):** Januari–April 2024 (**136.800 baris**) → bahan belajar AI.
   - **Data Try-Out (*Validation*):** Mei 2024 (**37.200 baris**) → untuk memilih setelan parameter terbaik.
   - **Data Ujian Akhir (*Test*):** Juni 2024 (**36.000 baris**) → bulan masa depan yang belum pernah dilihat AI sama sekali.

3. **Tanding 5 Peserta di Ujian Akhir Juni 2024:**
   Kita bandingkan 3 model AI dengan 2 "tebakan polos (*baseline*)" (misal nebak asal = sama persis dengan 1 jam lalu, atau sama persis dengan minggu lalu):

   | Peringkat | Peserta | Error RMSE *(makin kecil makin jago)* | Error WAPE *(%) | Akurasi $R^2$ *(maks 1,0)* |
   |---:|---|---:|---:|---:|
   | **Juara 1** | **`RandomForestRegressor` (60 pohon, depth 10)** | **22,20** | **15,01%** | **0,9426 (94,3%!)** |
   | 2 | `GBTRegressor` (depth 7, iter 40) | 23,40 | 15,89% | 0,9362 |
   | 3 | `LinearRegression` | 23,41 | 16,28% | 0,9361 |
   | 4 | Tebakan Polos: Sama dgn Minggu Lalu (`lag_168h`) | 32,67 | 21,12% | 0,8756 |
   | 5 | Tebakan Polos: Sama dgn 1 Jam Lalu (`lag_1h`) | 34,17 | 24,02% | 0,8639 |

   - **Artinya apa?** Model terbaik kita (**RandomForestRegressor**) mampu menjelaskan **94,26%** variasi permintaan taksi dan **memangkas kesalahan tebakan sebesar 32,06%** dibanding sekadar meniru minggu lalu!
   - **Cerita keren di grafik `14_actual_vs_pred_3zones.png`:** Pada Senin **3 Juni 2024**, tebakan polos "sama dengan minggu lalu" meleset jauh ke bawah karena 7 hari sebelumnya (27 Mei) adalah libur *Memorial Day* yang sepi. AI kita juga masih sedikit di bawah angka aslinya, tapi jauh lebih dekat karena ikut melihat data 1 jam terakhir.
   - **Kejujuran ilmiah (*Error Analysis*):** Kita juga mengecek kapan AI kita paling salah — ternyata di **Queens (bandara JFK/LGA)** lebih sulit ditebak daripada Manhattan (WAPE 18,41% vs 14,70%), kemungkinan karena tergantung jadwal pendaratan pesawat. 5 kesalahan terbesar semuanya terjadi saat permintaan **melonjak mendadak** dan AI menebak terlalu rendah: dini hari akhir pekan jam 01:00 di kawasan Village yang ramai hiburan malam (West Village, East Village, Greenwich Village South — 1–2 Juni) dan di bandara (JFK 27 Juni jam 01:00: aslinya 335, AI menebak 74).

### FASE 8 — Mengubah Prediksi Jadi Keputusan Nyata + Demo "Mesin Waktu" Delta Lake
1. **Simulasi Sebar 500 Taksi (`2024-06-07` pukul `18:00`):**
   - AI memperkirakan total 8.016,5 permintaan di Top 50 zona.
   - Dari 500 taksi, **450 unit** disebar proporsional sesuai prediksi + **50 unit (10%)** disiagakan sebagai cadangan.
   - Contoh: untuk **Midtown Center**, AI menebak **455 trip** → sarankan **26 taksi**, dan kenyataannya ada **482 trip** (cukup dekat). Tapi di **Upper East Side South** AI menebak 438 padahal aslinya 375 (meleset 63) — makanya ada 50 taksi cadangan.
2. **Demo Delta Lake *Time Travel* (Materi Pertemuan 4):**
   - Kita simpan tabel Gold dalam format **Delta Lake** (Versi 0, ukuran 3,15 MB).
   - Lalu kita simulasi koreksi data pada `Battery Park City` (`2024-01-01 00:00`) dari `14` trip jadi `19` trip (Versi 1, ukuran 3,66 MB).
   - Kita buktikan lewat **`DESCRIBE HISTORY`** perubahan itu terekam auditnya, dan dengan perintah **`versionAsOf=0`** kita bisa "kembali ke masa lalu" membaca angka `14` lagi!
   - Sekaligus kita buktikan secara nyata bahwa *Time Travel* menaikkan ukuran file (+0,52 MB) sehingga di produksi butuh **`VACUUM`** dan **Kebijakan Retensi** (berapa lama data disimpan sebelum diarsip/dihapus).

---

## 5. Peta Folder di `bigdata_project/` (Biar Kamu Tidak Bingung Lihat Isinya)

| Folder / File | Isinya Apa & Buat Apa? |
|---|---|
| `notebooks/BigData_NYC_Taxi_Demand.ipynb` | **Otak utama proyekmu** — semua kode Fase 1–8 beserta output & grafiknya sudah terekam di sini (selesai jalan dalam **20,50 menit**). |
| `data/bronze/` | Gudang data mentah asli (6 file Parquet NYC TLC + 1 CSV zona + 1 JSON cuaca). |
| `data/quarantine/` | Ruang karantina (DLQ) berisi 1,12 juta baris data yang melanggar aturan + catatan error-nya. *(Sekarang hanya dibuat di disk lokal Colab selama notebook jalan.)* |
| `data/silver/` | Gudang data bersih (19,21 juta baris Parquet-Snappy terpecah per bulan `year=2024/month=1..6`). *(Sekarang hanya dibuat di disk lokal Colab selama notebook jalan.)* |
| `data/benchmark/` | Salinan data Maret 2024 dalam 3 format (`csv_copy`, `parquet_snappy`, `parquet_zstd`) untuk uji kecepatan & ukuran. *(Sekarang hanya dibuat di disk lokal Colab selama notebook jalan.)* |
| `data/gold/` | Tabel final siap pakai: `demand_hourly` (218k baris), `demand_hourly_delta` (untuk Time Travel), `features` (25 fitur ML), dan `predictions` (hasil tebakan bulan Juni). |
| `models/best_demand_model/` | **File model AI yang sudah dilatih** (`RandomForestRegressor`) — inilah file yang kalau suatu saat dibuat aplikasi/website, tinggal di-*load* untuk menjawab prediksi secara instan! |
| `reports/figures/` | **16 grafik PNG tajam (150 dpi)** — tinggal kamu masukkan ke Word (laporan) dan PowerPoint (slide)! |
| `reports/metrics.json` & `*.csv` | Bukti angka mentah hasil eksekusi Colab (`ingestion_log`, `data_quality_report`, `phase_timings`, `metrics`). |
| `Laporan_Proyek_Akhir.md` | **Draf laporan lengkap BAB I–V** siap dipindahkan ke Microsoft Word untuk pengumpulan UAS. |
| `outline_presentasi.md` | **Panduan 15 slide presentasi** (sudah dibagi untuk 2 orang + naskah bicara + 10 prediksi pertanyaan dosen dan jawabannya). |
| `README.md` | Halaman ringkasan proyek (seperti halaman depan GitHub). |

---

## 6. Kalau Dosen Bertanya: *"Ini Nanti Dipakai di Aplikasinya Gimana?"*

Jawab dengan santai dan percaya diri:
> *"Model yang sudah dilatih tersimpan di `models/best_demand_model/`. Di lingkungan produksi, aplikasi operasional atau dashboard dispatch tinggal memanggil model ini setiap jam (lewat REST API / batch scoring) menggunakan data transaksi 1 jam terakhir + prakiraan cuaca untuk mengeluarkan peta rekomendasi penyebaran armada ke layar pengemudi — persis seperti fitur heatmap zona ramai di Gojek/Grab/Uber."*

---

## 7. Cheatsheet Angka Sakti (Hafalkan Sebelum Presentasi!)

Kalau kamu hafal 8 angka ini, kamu bakal kelihatan menguasai banget di depan dosen:
1. **Total data mentah:** **20,33 juta baris** (6 bulan Jan–Jun 2024, 326 MB Parquet + CSV zona + JSON cuaca).
2. **Hasil bersih vs karantina:** **94,50% valid** (19,21 juta → Silver) · **5,50% rusak** (1,12 juta → Quarantine/DLQ) · **selisih rekonsiliasi 0 baris**.
3. **Bukti keunggulan Parquet vs CSV:** **Parquet-Zstd 9,03× lebih hemat disk** (73,8 MB vs 666,6 MB) & **Parquet-Snappy 14,07× lebih cepat query** (0,68 dtk vs 9,60 dtk).
4. **Bukti *Data Skew*:** Zona terpadat (`Midtown Center`) **469,0× lebih ramai** dari nilai tengah zona lain.
5. **Model AI terbaik:** **`RandomForestRegressor`** (mengalahkan `GBTRegressor` dan `LinearRegression`).
6. **Akurasi ujian akhir (Juni 2024):** **RMSE 22,20 · WAPE 15,01% · $R^2$ 0,9426** — **error (RMSE) 32,06% lebih kecil** dibanding sekadar meniru minggu lalu!
7. **Bukti Delta Lake Time Travel:** Update 1 baris (v0=`14` → v1=`19`), `versionAsOf=0` kembali `14` utuh, ukuran naik +0,52 MB (butuh `VACUUM`).
8. **Total waktu jalan di Colab gratis:** **20,50 menit** (jauh di bawah batas 45 menit).
