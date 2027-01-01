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

Perubahan di tabel control baru berlaku setelah generator jalan pukul 19:00 WIB. Kalau perlu segera, trigger generator secara manual.

Untuk melihat perubahan tanpa menulis file, trigger generator dengan `dry_run` dicentang.

## Proses 2: menjalankan satu DAG

Setiap tag menjadi satu grup task yang bisa di-expand dan collapse di UI Airflow. Grup di dalam satu DAG tidak saling menunggu. Isi tiap grup:

```mermaid
flowchart LR
    wait["wait<br/>cek log dependencies"] --> compile["compile<br/>compile branch Dataform"] --> run["run<br/>jalankan tag, tunggu selesai"]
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

## Isi repository

| File | Isi |
|---|---|
| [dags/sophia_dag_generator.py](dags/sophia_dag_generator.py) | DAG `SOPHIA_DAG_GENERATOR` |
| [dags/sophia/control.py](dags/sophia/control.py) | Validasi baris control dan penulisan file DAG |
| [dags/sophia/runtime.py](dags/sophia/runtime.py) | Isi semua DAG hasil generate: menunggu, compile, run |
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

Jangan aktifkan mode ini di production, karena tabel akan dianggap siap padahal belum tentu.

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

### Izin yang dibutuhkan

Script tidak mengecek bagian ini. Minta ke admin GCP:

| Siapa | Izin |
|---|---|
| Service account Composer | BigQuery Job User di project; BigQuery Data Viewer untuk tabel control dan log; Dataform Editor di repository; Service Account User pada service account Dataform; tulis ke bucket Composer |
| Service account Dataform | BigQuery Job User di project; BigQuery Data Editor di dataset tujuan dan log; Data Viewer di dataset sumber |
| Yang menjalankan `apply` | Membuat tabel di dataset terkait; melihat Composer; menulis ke bucket Composer |

### Setelah deploy

1. Isi tabel control.
2. Trigger `SOPHIA_DAG_GENERATOR` dengan `dry_run` dicentang, lalu periksa daftar job di log-nya. Nama job tidak boleh sama dengan DAG lain di Composer itu.
3. Aktifkan (unpause) generator. DAG hasil generate langsung aktif pada jadwal berikutnya.

### Batasan

- Upload ke Composer **belum pernah dites** karena sandbox tidak punya Composer.
- SOPHIA hanya membaca satu tabel log. Kalau Bronze dan Silver punya tabel log di project lain, bagian ini perlu dikembangkan dulu.
- Butuh Airflow 3. Yang sudah dites hanya 3.3.
- Proses Bronze, Silver, dan Gold harus menulis ke tabel log. Tanpa log, DAG menunggu sampai batas waktu lalu gagal.
