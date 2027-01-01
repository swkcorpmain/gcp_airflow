# SOPHIA

**Secure Orchestrated Pipeline Helper for Integration & Automation**

SOPHIA membuat DAG Airflow (Cloud Composer) secara otomatis dari sebuah tabel BigQuery. Setiap DAG menjalankan Dataform berdasarkan `tag`, sesuai jadwalnya, **hanya setelah semua tabel sumbernya selesai diproses**.

Untuk menambah pipeline baru, cukup tambah baris di tabel control. Tidak perlu menulis DAG.

## Gambaran besar

```mermaid
flowchart LR
    control[("dataform_tag_control<br/>tag, jadwal, dependencies")]
    generator["SOPHIA_DAG_GENERATOR<br/>tiap jam"]
    files["dags/generated/<br/>satu file per job"]
    dags["DAG per job"]
    log[("log_migration_process<br/>status tiap tabel")]
    dataform["Dataform<br/>menjalankan per tag"]
    tables[("Tabel Silver dan Gold")]

    control --> generator --> files --> dags
    log -- "dependencies sudah Done?" --> dags
    dags -- "compile, lalu run" --> dataform
    dataform --> tables
    dataform -. "catat status selesai" .-> log
```

Ada dua proses yang terpisah:

1. **Generate** (tiap jam): tabel control diterjemahkan menjadi file DAG.
2. **Run** (sesuai cron masing-masing): tiap DAG menunggu dependencies, lalu menjalankan Dataform.

Garis putus-putus adalah tanggung jawab proses Dataform, bukan SOPHIA. Di development, langkah ini disimulasikan (lihat [Mode development](#mode-development)).

## Proses 1: generate DAG

`SOPHIA_DAG_GENERATOR` membaca seluruh tabel control, lalu menyamakan isi folder `dags/generated/` dengan isi tabel.

| Kolom | Dipakai untuk |
|---|---|
| `job` | Nama DAG. Baris dengan `job` yang sama digabung menjadi satu DAG |
| `tag` | Tag Dataform yang dijalankan. Satu DAG bisa berisi beberapa tag |
| `cron_value` | Jadwal, 5 kolom, dalam WIB |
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
| Baris salah (cron, JSON, nama, atau cron berbeda dalam satu job) | Job itu ditolak dan file lamanya tetap dipakai. Job lain tetap diproses, lalu generator berstatus gagal dan menyebut penyebabnya |
| Tidak ada satu pun job yang valid | Generator gagal dan tidak menghapus apa pun |

Jangan mengedit file di `dags/generated/` atau menghapus DAG dari UI. Keduanya akan kembali seperti isi tabel control.

Untuk melihat perubahan tanpa menulis file, trigger generator dengan `dry_run` dicentang.

## Proses 2: menjalankan satu DAG

Setiap tag di dalam DAG punya rangkaian task sendiri dan tidak saling menunggu:

```mermaid
flowchart LR
    wait["wait_TAG<br/>cek log dependencies"] --> compile["compile_TAG<br/>compile branch Dataform"] --> run["run_TAG<br/>jalankan tag, tunggu selesai"]
    run -. "development saja" .-> logtask["log_TAG"]
```

**`wait_TAG`** mengecek log tiap 5 menit, paling lama 6 jam, lalu gagal. Untuk setiap dependency, yang dilihat adalah baris log terbaru pada bussdate yang sama:

| Log terbaru | Keputusan |
|---|---|
| `process_desc` diawali `Done` | Siap |
| Isi lain, misalnya `Error ...` | Tetap menunggu, karena sumbernya mungkin dijalankan ulang |
| Belum ada baris | Tetap menunggu |

Log task ini menyebut tabel mana yang belum siap dan alasannya. Task ini tidak dibuat kalau dependencies kosong.

**`compile_TAG`** dijalankan setelah menunggu, supaya selalu memakai kode terbaru. Yang dijalankan adalah branch `main`, bukan workspace Dataform.

**`run_TAG`** menjalankan semua tabel yang memiliki tag itu dan menunggu hasilnya. Tag yang tidak ada di Dataform langsung gagal.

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
| [tests/](tests/) | Tes unit |

File DAG hasil generate hanya berisi data job dan satu panggilan ke `build_dag`. Karena itu, mengubah cara kerja semua DAG cukup dilakukan di `runtime.py`, tanpa generate ulang.

## Konfigurasi

Diatur lewat environment variable. Nilai default-nya untuk development.

| Variable | Default | Keterangan |
|---|---|---|
| `SOPHIA_PROJECT` | `sandbox-519508` | Project BigQuery dan Dataform |
| `SOPHIA_LOCATION` | `asia-southeast2` | Region BigQuery dan Dataform |
| `SOPHIA_CONTROL_TABLE` | `<project>.db_sandbox.dataform_tag_control` | Tabel control |
| `SOPHIA_LOG_TABLE` | `<project>.db_sandbox.log_migration_process` | Tabel log |
| `SOPHIA_DATAFORM_REPOSITORY` | `sophia-dataform` | Repository Dataform |
| `SOPHIA_DATAFORM_BRANCH` | `main` | Branch yang dijalankan |
| `SOPHIA_OUTPUT_DIR` | `dags/generated` | Folder hasil generate |
| `SOPHIA_POKE_SECONDS` | `300` | Jeda antar pengecekan log |
| `SOPHIA_WAIT_TIMEOUT_SECONDS` | `21600` | Batas waktu menunggu (6 jam) |
| `SOPHIA_SIMULATE_LOG` | `false` | Log dummy, khusus development |

## Mode development

Project sandbox belum memakai billing, sehingga Dataform tidak bisa `INSERT` ke tabel log. Dengan `SOPHIA_SIMULATE_LOG=true`, yang sudah dipasang di `scripts/airflow.sh`:

- `SOPHIA_DEV_BRONZE_LOG` menulis log `Done` untuk semua dependency berawalan `br_`, tiap hari pukul 05:30 WIB.
- Setiap tag mendapat task tambahan `log_TAG` yang menulis log `Done` setelah Dataform selesai.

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

## Memasang di Composer

Bagian ini **belum pernah dites**. Yang perlu disiapkan:

1. Salin isi `dags/` ke folder `dags/` di bucket Composer, kecuali `generated/` dan file khusus development.
2. Isi variable `SOPHIA_*`. `SOPHIA_OUTPUT_DIR` wajib mengarah ke `gs://<bucket-composer>/dags/generated`, karena Composer menyalin folder `dags/` satu arah dari bucket.
3. Beri service account Composer izin untuk membaca kedua tabel, menjalankan query BigQuery, menjalankan Dataform, dan menulis ke bucket.
4. Pastikan proses Bronze, Silver, dan Gold menulis ke tabel log. Tanpa log, DAG akan menunggu sampai batas waktu lalu gagal.
