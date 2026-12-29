# Analisis Transaksi Real-Time Kantin Kampus

Proyek akhir Analitik dan Skalabilitas Data. Setiap transaksi kasir mengalir ke dashboard tanpa dimuat ulang manual.

```mermaid
flowchart LR
  G[Generator Python] -->|1 pesan = 1 transaksi| K[(Kafka<br/>kantin_uji, kantin_harian,<br/>kantin_transaksi)]
  K --> S[Spark Structured Streaming]
  M[menu.csv] --> S
  S --> B[kantin.bronze]
  S --> V[kantin.silver]
  S --> R[kantin.rejected]
  V --> O[kantin.gold]
  O --> C[(ClickHouse<br/>kantin.penjualan)]
  C --> D[Metabase]
  subgraph Iceberg di MinIO
    B
    V
    R
    O
  end
```

## Prasyarat

- Docker Desktop dengan RAM minimal 4 GB untuk Docker, disk kosong minimal 10 GB
- macOS atau Linux. Di Windows, jalankan lewat WSL atau Git Bash
- VS Code (opsional). Buka folder ini, lalu **Terminal > Run Task** untuk memilih perintah tanpa mengetik

## Menjalankan

```bash
./kantin.sh mulai
```

Perintah ini membuat `.env` dari `.env.example`, membangun image, menyalakan layanan, dan membuat dashboard (sekitar 4 menit bila image sudah terunduh). Alamat dashboard dicetak di akhir dan disimpan di `dashboard/ALAMAT.txt`.

| Layanan | Alamat | Akun |
|---|---|---|
| Dashboard Metabase | http://localhost:3000 | `METABASE_ADMIN_*` di `.env` |
| Konsol MinIO | http://localhost:9001 | `MINIO_ROOT_*` di `.env` |
| Spark UI | http://localhost:4040 | tanpa akun |
| ClickHouse HTTP | http://localhost:8123 | `admin`, sandi di `.env` |

`#refresh=10` pada alamat dashboard mengaktifkan pembaruan otomatis tiap 10 detik.

## Urutan pengujian

| Perintah | Yang diuji | Hasil yang seharusnya |
|---|---|---|
| `./kantin.sh latihan` | Lima pesan | Bronze 5 = Silver 3 + Rejected 2; Rp25.000; gagal 33,33% |
| `./kantin.sh tambahan` | T005 di gerai B | 4 transaksi; Rp30.000; gagal 25% |
| `./kantin.sh kirim-ulang` | Rekap yang sama dikirim dua kali | Total tidak berubah |
| `./kantin.sh telat` | Data terlambat, time travel | L003 diterima, L005 ditolak |
| `./kantin.sh harian` | Simulasi satu hari operasional | 6.914 transaksi valid |
| `./kantin.sh volume` | 100 ribu, 500 ribu, 1 juta baris | Median di bawah 1.000 ms |
| `./kantin.sh beban` | 15 menit, 10/50/100 pesan per detik | Semua ID valid sampai di ClickHouse |
| `./kantin.sh pemulihan` | Spark dimatikan paksa | Tidak ada ID hilang atau ganda |
| `./kantin.sh cek rekonsiliasi` | Semua sesi | Kolom hasil berisi COCOK |

Lakukan `latihan` paling awal, saat Bronze masih kosong. ID yang sama dalam sesi yang sama dianggap duplikat, jadi untuk mengulang uji pakai nama sesi baru, misalnya `./kantin.sh beban beban_02`.

Perintah lain: `kpi SESI`, `kueri SESI`, `cek telusur ID SESI`, `cek snapshot`, `minio`, `dashboard`. Jalankan `./kantin.sh` untuk daftar lengkap.

## Contoh masukan

```json
{"id_transaksi": "T001", "waktu": "2026-12-20T12:00:10+08:00", "kode_menu": "M01", "jumlah": 2, "status": "sukses", "pembayaran": "tunai", "gerai": "A", "kasir": "K01", "jenis_pesanan": "bungkus", "sesi": "latihan"}
```

## Asal data

`data/sumber/transaksi_contoh.csv` adalah CSV dari dosen. Isinya 8 usaha dengan 5 kolom; proyek ini memakai baris Kantin (`KAN-`). `generator/siapkan_data.py` mengubah waktu ke WITA dan menghitung `jumlah = amount / harga`. Gerai, kasir, dan jenis pesanan tidak ada di CSV, jadi diisi nilai contoh dari slide 16. Data `hari_01`, `beban_01`, dan `pulih_01` adalah **data sintetis**.

## Pemulihan bila Spark berhenti

Container menyala ulang sendiri bila prosesnya gagal. Bila dihentikan manual:

```bash
docker compose start spark
```

Spark melanjutkan dari checkpoint di volume `spark-checkpoints`. Jangan hapus volume itu selama tabel Iceberg masih dipakai.

## Bila dashboard tidak berubah

| Gejala | Periksa |
|---|---|
| Pesan tidak ada di Kafka | Keluaran `generator/kirim.py`, nama topik |
| Bronze kosong | `docker compose logs spark` |
| Silver kosong | `./kantin.sh cek rekonsiliasi`, bagian alasan penolakan |
| ClickHouse tetap | Cari `ClickHouse menolak` di log Spark |
| Grafik tetap | Filter Sesi, dan `#refresh=10` pada alamat |

## Menghentikan

```bash
./kantin.sh berhenti
```

`./kantin.sh hapus-semua` menghapus layanan beserta seluruh datanya, setelah meminta konfirmasi.

## Isi folder

| Folder | Isi |
|---|---|
| `generator/` | Penyiapan data, pengirim JSONL, generator otomatis |
| `spark/jobs/pipeline.py` | Bronze, validasi, Silver, Rejected, Gold, kirim ke ClickHouse |
| `spark/jobs/cek.py` | Rekonsiliasi, telusur ID, snapshot, time travel |
| `clickhouse/init/`, `sql/` | Skema, hak akses, lima kueri analitik |
| `dashboard/` | Pembuat dashboard Metabase |
| `uji/`, `bukti/` | Uji volume; log, tabel hasil, dan tangkapan layar |
| `docs/` | Laporan dan presentasi |
