#!/bin/bash
# Satu pintu untuk semua perintah proyek. Jalankan tanpa argumen untuk melihat daftarnya.
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] || { cp .env.example .env; echo ".env dibuat dari .env.example"; }
set -a; . ./.env; set +a
mkdir -p bukti

alat()  { docker compose --profile alat run --rm --no-deps -T alat "$@" 2> >(grep -v -E 'Container|Network' >&2); }
cek()   { docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[1]' --driver-memory 512m \
            /opt/spark/jobs/cek.py "$@" 2> >(grep -E "Error|Exception" | head -5 >&2); }
ch()    { docker compose exec -T clickhouse clickhouse-client --user admin --password "$CLICKHOUSE_ADMIN_PASSWORD" "$@"; }
total() { ch -q "SELECT sum(sukses + gagal) FROM kantin.penjualan FINAL WHERE sesi = '$1'"; }

# Tunggu sampai ClickHouse memuat N transaksi valid untuk sebuah sesi
tunggu() {
  local n=0
  for _ in $(seq 1 "${3:-90}"); do
    n=$(total "$1"); [ "$n" -ge "$2" ] && { echo "ClickHouse: sesi $1 = $n transaksi valid"; return 0; }
    sleep 2
  done
  echo "Batas waktu habis: sesi $1 baru $n dari $2 transaksi" >&2; return 1
}
tunggu_spark() {
  for _ in $(seq 1 90); do
    docker compose logs --since "$1" spark 2>/dev/null | grep -q "PIPELINE SIAP" && { echo "Spark siap"; return 0; }
    sleep 2
  done
  echo "Spark belum siap; periksa: docker compose logs spark" >&2; return 1
}

case "${1:-bantuan}" in
  mulai)      # Nyalakan semua layanan dan siapkan dashboard
    docker compose build -q spark; docker compose --profile alat build -q alat
    alat python generator/siapkan_data.py
    docker compose up -d --wait minio kafka clickhouse metabase
    docker compose up -d spark
    tunggu_spark 24h
    alat python dashboard/siapkan_metabase.py
    docker compose ps ;;
  dashboard)  # Buat ulang dashboard Metabase
    alat python dashboard/siapkan_metabase.py ;;
  latihan)    # Uji lima pesan (slide 17-25)
    { alat python generator/kirim.py data/transaksi.jsonl kantin_uji
      echo "--- konsumen Kafka: urutan pesan"
      docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
        --topic kantin_uji --partition 0 --offset 0 --max-messages 5 --property print.offset=true 2>/dev/null
      tunggu latihan 3; cek tabel latihan; "$0" kueri latihan; } | tee bukti/latihan.log ;;
  tambahan)   # Kirim T005, angka dashboard harus berubah (slide 28)
    { echo "Sebelum:"; "$0" kpi latihan
      alat python generator/kirim.py data/tambahan.jsonl kantin_uji
      tunggu latihan 4; echo "Sesudah:"; "$0" kpi latihan; } | tee bukti/tambahan.log ;;
  kirim-ulang) # Kirim ulang rekap yang sama ke ClickHouse; total harus tetap (slide 24)
    { "$0" kpi latihan
      ch -q "INSERT INTO kantin.penjualan SELECT * REPLACE (versi + 1 AS versi) FROM kantin.penjualan FINAL WHERE sesi = 'latihan'"
      echo "Setelah rekap yang sama dikirim ulang:"; "$0" kpi latihan; } | tee bukti/kirim_ulang.log ;;
  telat)      # Uji data terlambat dan time travel (slide 23)
    { alat python generator/kirim.py data/telat_1_awal.jsonl kantin_uji; tunggu uji_telat 2
      echo "--- L003 terlambat 15 detik (dalam batas)"
      alat python generator/kirim.py data/telat_2_dalam_batas.jsonl kantin_uji; tunggu uji_telat 3
      cek timetravel
      alat python generator/kirim.py data/telat_3_maju.jsonl kantin_uji; tunggu uji_telat 4
      echo "--- L005 terlambat lebih dari 4 menit (di luar batas)"
      alat python generator/kirim.py data/telat_4_luar_batas.jsonl kantin_uji; sleep 20
      cek tabel uji_telat; } | tee bukti/data_terlambat.log ;;
  harian)     # Simulasi satu hari operasional untuk analisis: ./kantin.sh harian [sesi] [tanggal]
    s=${2:-hari_01}
    alat python generator/generator.py --sesi "$s" --hari "${3:-2026-12-21}" --topik kantin_harian --rusak 0.02 | tee "bukti/$s.log"
    tunggu "$s" "$(grep -c . "bukti/${s}_id.txt")" ;;
  beban)      # Uji streaming 15 menit: 10, 50, 100 pesan/detik (slide 32)
    s=${2:-beban_01}; mulai=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    ( while :; do docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' \
        | grep uas-kantin | sed "s/^/$(date '+%Y-%m-%d %H:%M:%S'),/"; sleep 15; done ) > "bukti/${s}_sumber_daya.csv" &
    pemantau=$!; trap 'kill $pemantau 2>/dev/null || true' EXIT
    alat python generator/generator.py --sesi "$s" --tahap "${3:-10:300,50:300,100:300}" --rusak 0.02 | tee "bukti/$s.log"
    tunggu "$s" "$(grep -c . "bukti/${s}_id.txt")"
    docker compose logs --no-log-prefix --since "$mulai" spark > "bukti/${s}_spark.log" 2>&1
    ch -q "SELECT * FROM kantin.metrik_batch WHERE selesai >= parseDateTimeBestEffort('$mulai') ORDER BY selesai FORMAT CSVWithNames" > "bukti/${s}_metrik.csv"
    cek snapshot > "bukti/${s}_snapshot.log"; "$0" kpi "$s" | tee -a "bukti/$s.log" ;;
  pemulihan)  # Matikan Spark saat generator berjalan, lalu nyalakan lagi (slide 33)
    s=${2:-pulih_01}
    { alat python generator/generator.py --sesi "$s" --tahap 20:100 > "bukti/${s}_generator.log" & gen=$!
      sleep 35
      echo "$(date '+%H:%M:%S') sebelum gangguan: $(total "$s") transaksi di ClickHouse"
      docker compose kill spark 2>/dev/null; echo "$(date '+%H:%M:%S') Spark dimatikan paksa"
      a=$(total "$s"); sleep 30
      echo "$(date '+%H:%M:%S') 30 detik kemudian ClickHouse tetap: $a -> $(total "$s"); generator masih mengirim"
      t=$(date -u +%Y-%m-%dT%H:%M:%SZ); docker compose start spark 2>/dev/null; echo "$(date '+%H:%M:%S') Spark dinyalakan lagi, checkpoint sama"
      tunggu_spark "$t"; wait $gen; cat "bukti/${s}_generator.log"
      tunggu "$s" "$(grep -c . "bukti/${s}_id.txt")"; echo "$(date '+%H:%M:%S') antrean habis"
      docker compose cp "bukti/${s}_id.txt" spark:/tmp/id.txt 2>/dev/null
      cek cocokkan /tmp/id.txt "$s"; "$0" kpi "$s"
      docker compose logs --no-log-prefix --since "$t" spark | grep "batch=" | head -5; } | tee "bukti/$s.log" ;;
  volume)     # Uji kueri 100 ribu, 500 ribu, 1 juta baris (slide 31)
    alat python uji/uji_volume.py | tee bukti/uji_volume.log ;;
  kpi)        # Lima indikator satu sesi: ./kantin.sh kpi SESI
    ch --param_sesi="$2" -q "SELECT sum(sukses + gagal) AS transaksi_valid, sum(sukses) AS pembayaran_sukses, sum(unit) AS barang_terjual, sum(pendapatan) AS pendapatan_rp, round(100 * sum(gagal) / sum(sukses + gagal), 2) AS persen_gagal FROM kantin.penjualan FINAL WHERE sesi = {sesi:String} FORMAT PrettyCompactMonoBlock" ;;
  kueri)      # Lima kueri analitik satu sesi: ./kantin.sh kueri SESI
    ch --param_sesi="$2" --format PrettyCompactMonoBlock --echo --multiquery < sql/kueri_analitik.sql ;;
  cek)        # Periksa Iceberg: ./kantin.sh cek rekonsiliasi | tabel SESI | telusur ID SESI | snapshot | timetravel
    shift; cek "$@" ;;
  minio)      # Daftar berkas tabel di MinIO
    docker compose exec -T minio sh -c 'mc alias set lokal http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null; for t in bronze silver gold rejected; do echo "== kantin/$t"; mc du --depth 2 lokal/warehouse/kantin/$t; mc find lokal/warehouse/kantin/$t/data --name "*.parquet" | tail -3; done' ;;
  berhenti)   # Hentikan layanan, data tetap tersimpan
    docker compose stop ;;
  hapus-semua) # Hapus layanan BESERTA datanya (volume proyek ini saja)
    read -r -p "Semua data proyek uas-kantin akan dihapus permanen. Ketik HAPUS: " j
    [ "$j" = HAPUS ] && docker compose --profile alat down -v ;;
  *) echo "Pemakaian: ./kantin.sh PERINTAH"; grep -E '^  [a-z-]+\) +#' "$0" | sed -E 's/^  ([a-z-]+)\) +# /\1|/' | column -t -s'|' ;;
esac
