# SOPHIA

**Secure Orchestrated Pipeline Helper for Integration & Automation**

SOPHIA membuat DAG Airflow (Cloud Composer) secara otomatis dari sebuah tabel BigQuery. Setiap DAG menjalankan Dataform berdasarkan `tag`, sesuai jadwalnya, **hanya setelah semua tabel sumbernya selesai diproses**.

Untuk menambah pipeline baru, cukup tambah baris di tabel control. Tidak perlu menulis DAG.

## Gambaran besar

```mermaid
flowchart LR
    control[("sophia_dataform_tag_control<br/>tag, jadwal, dependencies")]
    generator["SOPHIA_DAG_GENERATOR<br/>tiap hari 19:00"]
    files["dags/generated/<br/>satu file per job"]
    dags["DAG per job"]
    log[("sophia_log_migration_process<br/>status tiap tabel")]
    dataform["Dataform<br/>menjalankan per tag"]
    tables[("Tabel Silver dan Gold")]

    control --> generator --> files --> dags
    log -- "dependencies sudah Done?" --> dags
    dags -- "compile, lalu run" --> dataform
    dataform --> tables
    dataform -. "catat status selesai" .-> log
```

Ada dua proses yang terpisah:

1. **Generate** (tiap hari pukul 19:00 WIB): tabel control diterjemahkan menjadi file DAG.
2. **Run** (sesuai cron masing-masing): tiap DAG menunggu dependencies, lalu menjalankan Dataform.

Garis putus-putus adalah tanggung jawab proses Dataform, bukan SOPHIA. Di development, langkah ini disimulasikan (lihat [Mode development](#mode-development)).

## Proses 1: generate DAG

`SOPHIA_DAG_GENERATOR` membaca seluruh tabel control, lalu menyamakan isi folder `dags/generated/` dengan isi tabel.

| Kolom | Dipakai untuk |
|---|---|
| `job` | Nama DAG. Baris dengan `job` yang sama digabung menjadi satu DAG |
| `tag` | Tag Dataform yang dijalankan. Satu DAG bisa berisi beberapa tag |
| `cron_value` | Jadwal, 5 kolom, dalam WIB. Kalau jamnya berbeda dalam satu job, semua tag memakai jam paling awal dan generator mencatat `WARNING` di log-nya |
| `table_dependencies` | Tabel yang harus selesai dulu, misalnya `[{"dataset":"db_sandbox","table":"br_aw_customer"}]`. `[]` berarti langsung jalan |
| `is_on_prod` | Hanya baris `TRUE` yang dibuatkan DAG |
| `table_level`, `dataset_tag`, `env` | Label DAG di UI Airflow |
| `export_*` | Export opsional ke GCS atau VM setelah tag selesai, lihat [Export data](#export-data) |
| `email_*` | Email opsional setelah tag selesai, lihat [Notifikasi email](#notifikasi-email) |

Kolom lain di tabel control tidak dipakai.

Akibat perubahan di tabel:

| Di tabel control | Yang terjadi pada DAG |
|---|---|
| Baris baru | File dibuat |
| Baris berubah | File ditulis ulang |
| Baris dihapus atau `is_on_prod = FALSE` | File dihapus |
| Tidak ada perubahan | File tidak disentuh |
| Baris salah (cron, JSON, nama, atau pola hari yang berbeda dalam satu job, misalnya harian dan bulanan) | Job itu ditolak dan file lamanya tetap dipakai. Job lain tetap diproses, lalu generator berstatus gagal dan menyebut penyebabnya |
| Tidak ada satu pun job yang valid | Generator gagal dan tidak menghapus apa pun |

Jangan mengedit file di `dags/generated/` atau menghapus DAG dari UI. Keduanya akan kembali seperti isi tabel control.

Perubahan di tabel control baru berlaku setelah generator jalan pukul 19:00 WIB, kecuali kolom `export_*` dan `email_*`. Kalau perlu segera, trigger generator secara manual.

Untuk melihat perubahan tanpa menulis file, trigger generator dengan `dry_run` dicentang.

## Proses 2: menjalankan satu DAG

Setiap tag menjadi satu grup task yang bisa di-expand dan collapse di UI Airflow. Grup di dalam satu DAG tidak saling menunggu. Isi tiap grup:

```mermaid
flowchart LR
    wait["wait<br/>cek log dependencies"] --> compile["compile<br/>compile branch Dataform"] --> run["run<br/>jalankan tag, tunggu selesai"] --> export["export<br/>opsional"] --> email["email<br/>opsional"]
    run -. "development saja" .-> logtask["log"]
```

**`wait`** mengecek log tiap 5 menit, paling lama 6 jam, lalu gagal. Untuk setiap dependency, yang dilihat adalah baris log terbaru pada bussdate yang sama:

| Log terbaru | Keputusan |
|---|---|
| `process_desc` diawali `Done` | Siap |
| Isi lain, misalnya `Error ...` | Tetap menunggu, karena sumbernya mungkin dijalankan ulang |
| Belum ada baris | Tetap menunggu |

Log task ini menyebut tabel mana yang belum siap dan alasannya. Task ini tidak dibuat kalau dependencies kosong.

**`compile`** dijalankan setelah menunggu, supaya selalu memakai kode terbaru. Yang dijalankan adalah branch `main`, bukan workspace Dataform.

**`run`** menjalankan semua tabel yang memiliki tag itu dan menunggu hasilnya. Tag yang tidak ada di Dataform langsung gagal.

### Contoh alur Bronze ke Gold

Tidak ada sambungan langsung antar DAG. Gold menunggu Silver lewat tabel log.

```mermaid
sequenceDiagram
    participant B as Proses Bronze
    participant L as Tabel log
    participant S as DAG Silver (06:15)
    participant G as DAG Gold (07:00)
    participant D as Dataform

    B->>L: br_aw_sales_order_* Done
    S->>L: Bronze sudah Done?
    L-->>S: Ya
    S->>D: Jalankan tag D_AW_FACT_SALES
    G->>L: Silver sudah Done?
    L-->>G: Belum, cek lagi nanti
    D->>L: sl_aw_fact_sales Done
    G->>L: Silver sudah Done?
    L-->>G: Ya
    G->>D: Jalankan tag D_AW_SALES_SUMMARY
```

### bussdate

bussdate adalah tanggal data laporan, yaitu H-1 dari jadwal DAG dalam WIB. Jadwal 1 Januari 2027 berarti bussdate 31 Desember 2026.

- Nilainya dihitung dari jadwal, bukan dari jam saat ini, jadi menjalankan ulang run lama tetap memakai tanggal yang sama.
- Nilai ini dipakai untuk membaca log dan dikirim ke Dataform sebagai variabel `bussdate`.
- Untuk tanggal lain, trigger DAG secara manual dan isi `bussdate`.

## Export data

Setelah satu tag Dataform selesai, SOPHIA bisa mengirim datanya sebagai satu file CSV ke Google Cloud Storage, ke folder di VM lewat SFTP, atau ke keduanya. Ini opsional dan diatur per baris di tabel control:

| Kolom | Contoh | Isi |
|---|---|---|
| `export_query` | `SELECT * FROM ... WHERE bussdate = @bussdate` | Data yang di-export. **Kosong berarti tidak ada export** |
| `export_file_name` | `sales_growth_{bussdate}.csv` | Harus berakhiran `.csv`. Boleh memakai `{job}`, `{tag}`, dan `{bussdate}`. Kosong berarti `{tag}_{bussdate}.csv` |
| `export_gcs_path` | `gs://dist_data/dist_aw/` | Folder tujuan di GCS. Kosong berarti tidak ke GCS |
| `export_vm_path` | `/data/dist_aw/` | Folder tujuan di VM, harus sudah ada. Kosong berarti tidak ke VM |

- Kalau `export_query` terisi tetapi kedua path kosong, atau sebaliknya, task `export` berstatus `skipped`.
- Tujuan di luar daftar `SOPHIA_EXPORT_ALLOWED` ditolak. Daftar itu diatur admin lewat config, bukan di tabel control.
- Perubahan di empat kolom ini langsung berlaku pada run berikutnya, tanpa menunggu generator.
- File berformat CSV UTF-8 dengan pemisah koma dan header. Kolom `ARRAY` dan `STRUCT` ditolak.
- File dengan nama yang sama ditimpa. Di VM, file ditulis dulu sebagai `.part` lalu diganti namanya setelah lengkap, supaya tidak ada yang membaca file setengah jadi.
- Query hanya boleh satu `SELECT`, membaca paling banyak 100 GB, dan menghasilkan file paling besar sekitar 1 GB. File dibuat di disk worker Airflow.
- Email dikirim setelah export. Kalau export gagal, email tag itu tidak dikirim, tetapi data tetap tercatat selesai dan tag lain tetap jalan.
- Query berjalan dengan izin service account Composer, sama seperti `email_query`.

Airflow yang menulis filenya, bukan export bawaan BigQuery, karena BigQuery mengharuskan bucket di lokasi yang sama dengan dataset. Multi-region `ASIA` tidak mencakup Jakarta (`asia-southeast2`).

Login VM dibaca dari connection Airflow `sftp_default`. Isi juga bagian extra dengan host key dari admin VM. Tanpa itu, SOPHIA menolak mengirim, karena identitas servernya tidak bisa dipastikan:

```json
{"no_host_key_check": "false", "host_key": "ssh-ed25519 AAAA..."}
```

## Notifikasi email

Setiap selesai menjalankan satu tag Dataform, SOPHIA bisa mengirim email ke stakeholder. Ini opsional dan diatur per baris di tabel control:

| Kolom | Isi |
|---|---|
| `email_to` | Alamat penerima, dipisah koma. **Kosong berarti tidak ada email untuk tag itu** |
| `email_subject` | Boleh memakai `{job}`, `{tag}`, dan `{bussdate}`. Kosong berarti memakai judul standar |
| `email_query` | Query statistik yang tampil sebagai tabel di body email. Boleh kosong |
| `email_disclaimer_top` | Disclaimer di bagian atas body email. Boleh kosong |
| `email_disclaimer_bottom` | Disclaimer di bagian bawah body email. Boleh kosong |

Contoh `email_query`. `@bussdate` diisi otomatis oleh SOPHIA, dan nama kolom menjadi judul tabel:

```sql
SELECT category_name AS Kategori, current_sales AS `Bulan ini`, growth_pct AS `Growth %`
FROM `project.dataset.D_AW_SALES_GROWTH`
WHERE bussdate = @bussdate
ORDER BY current_sales DESC
```

- Alamat dengan domain di luar `SOPHIA_EMAIL_DOMAINS` ditolak. Daftar itu diatur admin lewat config, bukan di tabel control.
- Perubahan di lima kolom ini langsung berlaku pada run berikutnya, tanpa menunggu generator.
- Email dikirim oleh task `email` setelah `run` dan `export` sukses, tanpa menunggu tag lain di DAG yang sama. Kalau tag gagal, emailnya tidak dikirim. Tanpa penerima, task ini berstatus `skipped`.
- Disclaimer adalah teks biasa. Baris baru dipertahankan, sedangkan tag HTML tampil apa adanya.
- Hanya satu `SELECT` yang diterima. Query yang membaca lebih dari 10 GB ditolak.
- Yang tampil paling banyak 50 baris. Angka desimal diberi pemisah ribuan. Untuk format lain, pakai `FORMAT()` di query.
- Kalau query atau alamatnya salah, email itu tidak terkirim dan DAG berstatus gagal. Tag lain tetap jalan, dan data tetap tercatat selesai.
- Menjalankan ulang tag akan mengirim email lagi.
- Query berjalan dengan izin service account Composer. Batasi siapa yang boleh mengubah tabel control, karena hasil query dikirim ke alamat yang tertulis di situ.

Server email dibaca dari connection Airflow `smtp_default`, termasuk alamat pengirimnya (`from_email`). Password disimpan di connection itu, bukan di tabel atau config.

Untuk port 465 (SSL sejak awal), centang **Disable TLS** di connection, karena pilihan itu hanya mematikan STARTTLS. Untuk port 587 (STARTTLS), centang **Disable SSL**. Keduanya tetap terenkripsi.

## Isi repository

| File | Isi |
|---|---|
| [dags/sophia_dag_generator.py](dags/sophia_dag_generator.py) | DAG `SOPHIA_DAG_GENERATOR` |
| [dags/sophia/control.py](dags/sophia/control.py) | Validasi baris control dan penulisan file DAG |
| [dags/sophia/runtime.py](dags/sophia/runtime.py) | Isi semua DAG hasil generate: menunggu, compile, run |
| [dags/sophia/export.py](dags/sophia/export.py) | Nama file, tujuan, dan penulisan CSV untuk export |
| [dags/sophia/notification.py](dags/sophia/notification.py) | Isi email notifikasi |
| [dags/sophia/settings.py](dags/sophia/settings.py) | Semua konfigurasi |
| `dags/generated/` | Hasil generate, tidak disimpan di Git |
| [dags/sophia_dev_bronze_log.py](dags/sophia_dev_bronze_log.py) | Khusus development: log dummy Bronze |
| `dags/sophia_smoke_test.py`, `dags/sophia_bigquery_smoke_test.py` | Cek instalasi Airflow dan koneksi BigQuery |
| [scripts/airflow.sh](scripts/airflow.sh) | Menjalankan Airflow lokal di WSL |
| [deploy/](deploy/) | Config per environment dan script deploy |
| [tests/](tests/) | Tes unit |

File DAG hasil generate hanya berisi data job dan satu panggilan ke `build_dag`. Karena itu, mengubah cara kerja semua DAG cukup dilakukan di `runtime.py`, tanpa generate ulang.

## Konfigurasi

Urutan yang dipakai: environment variable, lalu `dags/sophia/config.env` (ditulis oleh script deploy), lalu default di bawah, yaitu sandbox development.

| Variable | Default | Keterangan |
|---|---|---|
| `SOPHIA_PROJECT` | `sandbox-519508` | Project BigQuery dan Dataform |
| `SOPHIA_LOCATION` | `asia-southeast2` | Region BigQuery dan Dataform |
| `SOPHIA_CONTROL_TABLE` | `<project>.db_sandbox.sophia_dataform_tag_control` | Tabel control |
| `SOPHIA_LOG_TABLE` | `<project>.db_sandbox.sophia_log_migration_process` | Tabel log |
| `SOPHIA_EXPORT_ALLOWED` | kosong | Folder yang boleh menerima export, dipisah koma, misalnya `gs://bucket/folder/,/data/folder/`. Kosong berarti semua export ditolak. Jangan isi bucket milik Composer |
| `SOPHIA_EMAIL_DOMAINS` | kosong | Domain email yang boleh menerima notifikasi, dipisah koma. Kosong berarti semua email ditolak |
| `SOPHIA_DAG_PREFIX` | kosong | Awalan semua nama DAG, supaya tidak bentrok dengan DAG lain |
| `SOPHIA_EMAIL_PREVIEW_DIR` | kosong | Khusus development: simpan email sebagai file HTML di folder ini, tidak dikirim |
| `SOPHIA_DATAFORM_REPOSITORY` | `sophia-dataform` | Repository Dataform |
| `SOPHIA_DATAFORM_BRANCH` | `main` | Branch yang dijalankan |
| `SOPHIA_OUTPUT_DIR` | `dags/generated` | Folder hasil generate |
| `SOPHIA_POKE_SECONDS` | `300` | Jeda antar pengecekan log |
| `SOPHIA_WAIT_TIMEOUT_SECONDS` | `21600` | Batas waktu menunggu (6 jam) |
| `SOPHIA_SIMULATE_LOG` | `false` | Log dummy, khusus development |

## Mode development

Project sandbox belum memakai billing, sehingga Dataform tidak bisa `INSERT` ke tabel log. Dengan `SOPHIA_SIMULATE_LOG=true`, yang sudah dipasang di `scripts/airflow.sh`:

- `SOPHIA_DEV_BRONZE_LOG` menulis log `Done` untuk semua dependency berawalan `br_`, tiap hari pukul 05:30 WIB.
- Setiap tag mendapat task tambahan `log` yang menulis log `Done` setelah Dataform selesai.

Email juga tidak dikirim dari laptop, tetapi disimpan di folder `email_preview/`.
Untuk mengirim sungguhan, buat connection `smtp_default`, lalu jalankan `SOPHIA_EMAIL_PREVIEW_DIR= bash scripts/airflow.sh standalone`.

Jangan aktifkan `SOPHIA_SIMULATE_LOG` di production, karena tabel akan dianggap siap padahal belum tentu.

Menjalankan Airflow lokal (Airflow 3.3.1, Python 3.12, sudah terpasang di `~/sophia-airflow` dalam WSL):

```bash
gcloud auth application-default login   # sekali saja
bash scripts/airflow.sh standalone      # UI di http://localhost:8080
```

Menjalankan tes:

```bash
~/sophia-airflow/.venv/bin/python -m unittest discover -s tests
```

## Deploy

Kode sama untuk semua environment. Yang berbeda hanya satu file config. Script-nya cukup butuh Python dan `gcloud` yang sudah login, jadi bisa dijalankan di Cloud Shell.

```bash
cp deploy/kantor.env.example deploy/kantor.env    # lalu isi
python3 deploy/deploy.py check deploy/kantor.env
python3 deploy/deploy.py apply deploy/kantor.env
```

**`check`** hanya membaca. Yang dicek: region dataset, tabel control dan log beserta kolomnya, repository Dataform, serta status dan versi Airflow di Composer.

**`apply`** menjalankan `check` dulu dan berhenti kalau ada yang `GAGAL`. Setelah dikonfirmasi dengan mengetik `ya`, script ini:

- membuat tabel control atau log yang belum ada. Tabel yang sudah ada tidak pernah ditimpa
- meng-upload `dags/sophia/`, `dags/sophia_dag_generator.py`, dan config ke bucket Composer. File development tidak ikut, dan file DAG lain di bucket tidak disentuh

DAG hasil generate disimpan di `dags/sophia_generated/` pada bucket. Untuk memperbarui SOPHIA, jalankan `apply` lagi.

Kalau tabel control sudah ada tetapi belum punya kolom export dan email, `check` menyatakan `GAGAL`. Tambahkan dulu, data lama tidak berubah:

```sql
ALTER TABLE `project.dataset.tabel_control`
  ADD COLUMN IF NOT EXISTS email_to STRING,
  ADD COLUMN IF NOT EXISTS email_subject STRING,
  ADD COLUMN IF NOT EXISTS email_query STRING,
  ADD COLUMN IF NOT EXISTS email_disclaimer_top STRING,
  ADD COLUMN IF NOT EXISTS email_disclaimer_bottom STRING,
  ADD COLUMN IF NOT EXISTS export_query STRING,
  ADD COLUMN IF NOT EXISTS export_file_name STRING,
  ADD COLUMN IF NOT EXISTS export_gcs_path STRING,
  ADD COLUMN IF NOT EXISTS export_vm_path STRING;
```

### Izin yang dibutuhkan

Script tidak mengecek bagian ini. Minta ke admin GCP:

| Siapa | Izin |
|---|---|
| Service account Composer | BigQuery Job User di project; BigQuery Data Viewer untuk tabel control, log, dan semua tabel yang dipakai `email_query` dan `export_query`; Storage Object User di bucket tujuan export; Dataform Editor di repository; Service Account User pada service account Dataform; tulis ke bucket Composer |
| Service account Dataform | BigQuery Job User di project; BigQuery Data Editor di dataset tujuan dan log; Data Viewer di dataset sumber |
| Yang menjalankan `apply` | Membuat tabel di dataset terkait; melihat Composer; menulis ke bucket Composer |

### Setelah deploy

1. Isi tabel control. Kalau memakai email, isi juga kolom `email_*`, lalu buat connection `smtp_default` di Airflow. Kalau memakai export ke VM, buat connection `sftp_default`, pastikan paket `apache-airflow-providers-sftp` terpasang di Composer, dan Composer bisa menjangkau port SFTP VM.
2. Trigger `SOPHIA_DAG_GENERATOR` dengan `dry_run` dicentang, lalu periksa daftar job di log-nya. Nama job ditambah `SOPHIA_DAG_PREFIX` tidak boleh sama dengan DAG lain di Composer itu.
3. Aktifkan (unpause) generator. DAG hasil generate langsung aktif pada jadwal berikutnya.

### Keamanan

- Query di tabel control berjalan dengan izin service account Composer. Batasi siapa yang boleh mengubah tabel itu, dan beri service account akses baca hanya ke dataset yang perlu.
- Isi `SOPHIA_EXPORT_ALLOWED` dan `SOPHIA_EMAIL_DOMAINS` sesempit mungkin.
- CSV berisi data apa adanya. Teks yang diawali `=`, `+`, `-`, atau `@` bisa dibaca Excel sebagai formula, jadi berhati-hatilah kalau sumbernya input bebas.

### Batasan

- Upload ke Composer **belum pernah dites** karena sandbox tidak punya Composer.
- Pengiriman lewat server email kantor belum pernah dites.
- Export baru dites ke server GCS dan SFTP tiruan, belum ke bucket dan VM sungguhan.
- SOPHIA hanya membaca satu tabel log. Kalau Bronze dan Silver punya tabel log di project lain, bagian ini perlu dikembangkan dulu.
- Butuh Airflow 3. Yang sudah dites hanya 3.3.
- Proses Bronze, Silver, dan Gold harus menulis ke tabel log. Tanpa log, DAG menunggu sampai batas waktu lalu gagal.
