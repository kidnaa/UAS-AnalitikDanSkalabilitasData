"""Pipeline streaming Kantin Kampus.

Kafka -> kantin.bronze -> kantin.silver + kantin.rejected -> kantin.gold -> ClickHouse

Setiap micro-batch menjalankan proses_batch(). Bila Spark mati di tengah batch,
Spark mengulang batch yang sama dari checkpoint. Karena itu setiap penulisan dibuat
aman diulang: kunci (topik, partisi, offset) yang sudah tersimpan tidak ditulis lagi.
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StringType, StructField, StructType

TOPIK = os.environ["KAFKA_TOPIK"]
TOLERANSI_MENIT = int(os.environ["TOLERANSI_MENIT"])
KUNCI_PESAN = ["topik", "partisi", "offset"]
KUNCI_GOLD = ["sesi", "menit", "gerai", "kode_menu", "pembayaran"]

KOLOM_PESAN = ["id_transaksi", "waktu", "kode_menu", "jumlah", "status",
               "pembayaran", "gerai", "kasir", "jenis_pesanan", "sesi"]
# Semua kolom dibaca sebagai teks dulu, supaya nilai yang salah tipe
# bisa ditolak dengan alasan yang jelas (bukan diam-diam menjadi null).
SKEMA = StructType([StructField(k, StringType()) for k in KOLOM_PESAN])

spark = SparkSession.builder.appName("kantin-pipeline").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def log(teks):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {teks}", flush=True)


# ------------------------------------------------------------------ tabel
def siapkan_tabel():
    spark.sql("CREATE NAMESPACE IF NOT EXISTS kantin")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS kantin.bronze (
            topik STRING, partisi INT, offset BIGINT,
            isi STRING COMMENT 'teks asli pesan',
            waktu_kirim TIMESTAMP COMMENT 'timestamp Kafka',
            waktu_masuk TIMESTAMP COMMENT 'saat dibaca Spark')
        USING iceberg PARTITIONED BY (days(waktu_masuk))""")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS kantin.silver (
            id_transaksi STRING, waktu TIMESTAMP COMMENT 'waktu kejadian di kasir',
            tanggal DATE, kode_menu STRING, jumlah INT, status STRING, pembayaran STRING,
            gerai STRING, kasir STRING, jenis_pesanan STRING, sesi STRING,
            harga_satuan BIGINT, pendapatan BIGINT,
            topik STRING, partisi INT, offset BIGINT, waktu_masuk TIMESTAMP)
        USING iceberg PARTITIONED BY (tanggal)""")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS kantin.rejected (
            topik STRING, partisi INT, offset BIGINT, isi STRING,
            id_transaksi STRING, sesi STRING, alasan STRING, waktu_masuk TIMESTAMP)
        USING iceberg PARTITIONED BY (days(waktu_masuk))""")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS kantin.gold (
            sesi STRING, menit TIMESTAMP, tanggal DATE, gerai STRING, kode_menu STRING,
            pembayaran STRING, sukses BIGINT, gagal BIGINT, unit BIGINT,
            pendapatan BIGINT, versi BIGINT)
        USING iceberg PARTITIONED BY (tanggal)""")


def baca_menu():
    menu = spark.read.option("header", True).csv("/data/menu.csv").select(
        "kode_menu", "nama_menu", "kategori", F.col("harga_satuan").cast("bigint"))
    baris = [r.asDict() for r in menu.collect()]
    kode = [b["kode_menu"] for b in baris]
    if len(kode) != len(set(kode)) or any(not b["harga_satuan"] for b in baris):
        raise ValueError("menu.csv: kode_menu harus unik dan harga harus bilangan bulat positif")
    kirim_clickhouse("kantin.menu", baris)
    return menu.select("kode_menu", "harga_satuan").cache()


# ------------------------------------------------------------- ClickHouse
def kirim_clickhouse(tabel, baris):
    if not baris:
        return
    kueri = urllib.parse.urlencode({"query": f"INSERT INTO {tabel} FORMAT JSONEachRow"})
    permintaan = urllib.request.Request(
        f"{os.environ['CLICKHOUSE_URL']}/?{kueri}",
        data="\n".join(json.dumps(b) for b in baris).encode(),
        headers={"X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
                 "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"]})
    try:
        with urllib.request.urlopen(permintaan, timeout=60) as r:
            r.read()
    except urllib.error.HTTPError as e:   # tampilkan alasan dari ClickHouse di log Spark
        raise RuntimeError(f"ClickHouse menolak {tabel}: {e.read().decode()[:500]}") from e


# -------------------------------------------------------------- validasi
def validasi(mentah):
    """Tambahkan kolom `alasan`; null berarti pesan valid."""
    d = mentah.withColumn("d", F.from_json("isi", SKEMA))
    for k in KOLOM_PESAN:
        d = d.withColumn(k, F.trim(F.col(f"d.{k}")))
    d = (d.drop("d")
         .withColumn("status", F.lower("status"))
         .withColumn("status", F.when(F.col("status").isin("sukses", "berhasil", "success"), "sukses")
                                .when(F.col("status").isin("gagal", "failed"), "gagal")
                                .otherwise(F.col("status")))
         .withColumn("pembayaran", F.lower("pembayaran"))
         .withColumn("pembayaran", F.when(F.col("pembayaran") == "cash", "tunai")
                                    .otherwise(F.col("pembayaran")))
         .withColumn("jumlah_angka", F.when(F.col("jumlah").rlike(r"^-?\d{1,9}$"),
                                            F.col("jumlah").cast("int")))
         .withColumn("waktu_kejadian",
                     F.when(F.col("waktu").rlike(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d.*(Z|[+-]\d\d:\d\d)$"),
                            F.to_timestamp("waktu")))
         .join(F.broadcast(MENU), "kode_menu", "left"))

    def kosong(k):
        return F.col(k).isNull() | (F.col(k) == "")

    semua_kosong = F.lit(True)
    for k in KOLOM_PESAN:
        semua_kosong = semua_kosong & F.col(k).isNull()
    alasan = F.when(semua_kosong, "json_tidak_terbaca")
    for k in KOLOM_PESAN:
        alasan = alasan.when(kosong(k), f"kolom_kosong:{k}")
    alasan = (alasan
              .when(F.col("waktu_kejadian").isNull(), "waktu_tidak_terbaca")
              .when(F.col("jumlah_angka").isNull(), "jumlah_bukan_bilangan_bulat")
              .when(F.col("jumlah_angka") <= 0, "jumlah_tidak_positif")
              .when(F.col("harga_satuan").isNull(), "kode_menu_tidak_dikenal")
              .when(~F.col("status").isin("sukses", "gagal"), "status_tidak_dikenal")
              .when(~F.col("pembayaran").isin("tunai", "qris"), "pembayaran_tidak_dikenal"))
    return d.withColumn("alasan", alasan)


def tandai_duplikat_dan_terlambat(d, silver_lama):
    # 1. Duplikat di dalam batch: pesan valid pertama yang dipakai.
    urut = Window.partitionBy("sesi", "id_transaksi", F.col("alasan").isNull()) \
                 .orderBy("waktu_kirim", *KUNCI_PESAN)
    d = d.withColumn("urutan", F.row_number().over(urut))
    # 2. Duplikat terhadap kiriman sebelumnya yang sudah ada di Silver.
    lama = silver_lama.select("sesi", "id_transaksi").withColumn("sudah_ada", F.lit(True))
    d = d.join(lama, ["sesi", "id_transaksi"], "left")
    # 3. Terlambat: lebih tua dari (waktu kejadian terbaru di Silver - toleransi).
    batas = silver_lama.groupBy("sesi").agg(
        (F.max("waktu") - F.expr(f"INTERVAL {TOLERANSI_MENIT} MINUTES")).alias("batas_waktu"))
    d = d.join(F.broadcast(batas), "sesi", "left")
    return d.withColumn(
        "alasan",
        F.when(F.col("alasan").isNotNull(), F.col("alasan"))
         .when((F.col("urutan") > 1) | F.col("sudah_ada"), "duplikat")
         .when(F.col("waktu_kejadian") < F.col("batas_waktu"), "terlambat_melewati_toleransi"))


# ----------------------------------------------------------- micro-batch
batch_pertama = True  # hanya batch pertama setelah start yang mungkin berupa pengulangan


def tulis(df, tabel, awal):
    """Tambahkan baris; pada batch ulangan, lewati offset yang sudah tersimpan."""
    if batch_pertama:
        tersimpan = (spark.table(tabel).join(F.broadcast(awal), ["topik", "partisi"])
                     .where("offset >= offset_awal").select(KUNCI_PESAN))
        df = df.join(tersimpan, KUNCI_PESAN, "left_anti")
    df.writeTo(tabel).append()


def perbarui_gold(valid):
    """Hitung ulang total lengkap hanya untuk kelompok yang berubah."""
    kunci = valid.withColumn("menit", F.date_trunc("minute", "waktu")) \
                 .select(*KUNCI_GOLD, "tanggal").distinct().cache()
    tanggal = [r.tanggal for r in kunci.select("tanggal").distinct().collect()]
    if not tanggal:
        return 0
    rekap = (spark.table("kantin.silver")
             .where(F.col("tanggal").isin(tanggal))        # hanya partisi terkait
             .withColumn("menit", F.date_trunc("minute", "waktu"))
             .join(F.broadcast(kunci), KUNCI_GOLD + ["tanggal"], "left_semi")
             .groupBy(*KUNCI_GOLD, "tanggal")
             .agg(F.sum(F.expr("int(status = 'sukses')")).alias("sukses"),
                  F.sum(F.expr("int(status = 'gagal')")).alias("gagal"),
                  F.sum(F.expr("if(status = 'sukses', jumlah, 0)")).alias("unit"),
                  F.sum("pendapatan").alias("pendapatan"))
             .withColumn("versi", F.lit(time.time_ns() // 1_000_000))
             .cache())
    rekap.createOrReplaceTempView("rekap_baru")
    spark.sql("""
        MERGE INTO kantin.gold g USING rekap_baru r
        ON  g.tanggal = r.tanggal AND g.sesi = r.sesi AND g.menit = r.menit
        AND g.gerai = r.gerai AND g.kode_menu = r.kode_menu AND g.pembayaran = r.pembayaran
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    baris = [r.asDict() for r in rekap.withColumn("menit", F.unix_timestamp("menit"))
                                      .drop("tanggal").collect()]
    kirim_clickhouse("kantin.penjualan", baris)
    rekap.unpersist()
    kunci.unpersist()
    return len(baris)


def proses_batch(df, batch_id):
    global batch_pertama
    mulai = time.time()
    mentah = df.select(
        F.col("topic").alias("topik"), F.col("partition").alias("partisi"), "offset",
        F.col("value").cast("string").alias("isi"), F.col("timestamp").alias("waktu_kirim"),
        F.current_timestamp().alias("waktu_masuk")).persist()
    ringkas = mentah.agg(F.count("*").alias("n"),
                         F.min(F.col("waktu_kirim").cast("double")).alias("tertua"),
                         F.avg(F.col("waktu_kirim").cast("double")).alias("rata")).first()
    if ringkas.n == 0:
        mentah.unpersist()
        return
    awal = mentah.groupBy("topik", "partisi").agg(F.min("offset").alias("offset_awal")).cache()

    # BRONZE: semua pesan apa adanya
    tulis(mentah, "kantin.bronze", awal)

    # Keadaan Silver SEBELUM batch ini (penting saat batch diulang)
    silver_lama = (spark.table("kantin.silver").join(F.broadcast(awal), ["topik", "partisi"], "left")
                   .where("offset_awal IS NULL OR offset < offset_awal"))
    hasil = tandai_duplikat_dan_terlambat(validasi(mentah), silver_lama).persist()
    jumlah = {r.alasan: r["count"] for r in hasil.groupBy("alasan").count().collect()}

    # SILVER: transaksi valid dan unik, pendapatan nol bila pembayaran gagal
    valid = hasil.where("alasan IS NULL").select(
        "id_transaksi", F.col("waktu_kejadian").alias("waktu"),
        F.to_date("waktu_kejadian").alias("tanggal"), "kode_menu",
        F.col("jumlah_angka").alias("jumlah"), "status", "pembayaran", "gerai", "kasir",
        "jenis_pesanan", "sesi", "harga_satuan",
        F.expr("if(status = 'sukses', jumlah_angka * harga_satuan, 0L)").alias("pendapatan"),
        *KUNCI_PESAN, "waktu_masuk")
    n_valid = jumlah.pop(None, 0)
    if n_valid:
        tulis(valid, "kantin.silver", awal)

    # REJECTED: salinan pesan beserta alasannya
    if jumlah:
        tulis(hasil.where("alasan IS NOT NULL").select(
            *KUNCI_PESAN, "isi", "id_transaksi", "sesi", "alasan", "waktu_masuk"),
            "kantin.rejected", awal)

    # GOLD + ClickHouse
    n_gold = perbarui_gold(valid) if n_valid else 0

    selesai = time.time()
    kirim_clickhouse("kantin.metrik_batch", [{
        "selesai": f"{selesai:.3f}", "batch_id": batch_id, "pesan": ringkas.n,
        "silver": n_valid, "rejected": ringkas.n - n_valid,
        "durasi_ms": int((selesai - mulai) * 1000),
        "latensi_rata_ms": int((selesai - ringkas.rata) * 1000),
        "latensi_maks_ms": int((selesai - ringkas.tertua) * 1000)}])
    log(f"batch={batch_id} pesan={ringkas.n} silver={n_valid} rejected={jumlah or 0} "
        f"gold_berubah={n_gold} durasi={selesai - mulai:.1f}s "
        f"latensi_maks={selesai - ringkas.tertua:.1f}s")
    for t in (hasil, awal, mentah):
        t.unpersist()
    batch_pertama = False


# ------------------------------------------------------------------ main
siapkan_tabel()
MENU = baca_menu()

aliran = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
          .option("subscribe", TOPIK)
          .option("startingOffsets", "earliest")   # hanya berlaku saat checkpoint masih kosong
          .option("maxOffsetsPerTrigger", 5000)    # batasi beban saat mengejar antrean
          .load())

kueri = (aliran.writeStream.foreachBatch(proses_batch)
         .option("checkpointLocation", "/opt/spark/checkpoints/kantin")
         .trigger(processingTime=os.environ["INTERVAL_BATCH"])
         .start())
log(f"PIPELINE SIAP topik={TOPIK} toleransi={TOLERANSI_MENIT} menit")
kueri.awaitTermination()
