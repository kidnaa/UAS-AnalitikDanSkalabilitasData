"""Pemeriksaan tabel Iceberg lewat Spark SQL.

cek.py rekonsiliasi             jumlah Bronze = Silver + Rejected, Gold = Silver, per sesi
cek.py tabel SESI               isi Silver, Rejected, dan Gold sebuah sesi (maks 20 baris)
cek.py telusur ID SESI          ikuti satu ID dari Bronze sampai Gold
cek.py snapshot                 riwayat snapshot Silver
cek.py timetravel [ID1 ID2]     bandingkan dua versi Silver (bawaan: dua snapshot terakhir)
cek.py cocokkan BERKAS SESI     cocokkan daftar ID terkirim dengan Silver
"""
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("kantin-cek").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def tampil(judul, kueri, n=20):
    print(f"\n== {judul}")
    spark.sql(kueri).show(n, truncate=False)


def rekonsiliasi():
    sesi = "coalesce(get_json_object(isi, '$.sesi'), '(tanpa sesi)')"
    tampil("Rekonsiliasi per sesi", f"""
        WITH b AS (SELECT {sesi} sesi, count(*) bronze FROM kantin.bronze GROUP BY 1),
             s AS (SELECT sesi, count(*) silver, count(DISTINCT id_transaksi) id_unik,
                          sum(pendapatan) rp_silver FROM kantin.silver GROUP BY 1),
             r AS (SELECT {sesi} sesi, count(*) rejected FROM kantin.rejected GROUP BY 1),
             g AS (SELECT sesi, sum(sukses + gagal) trx_gold, sum(pendapatan) rp_gold
                   FROM kantin.gold GROUP BY 1)
        SELECT b.sesi, bronze, coalesce(silver, 0) silver, coalesce(rejected, 0) rejected,
               id_unik, rp_silver, rp_gold,
               if(bronze = coalesce(silver, 0) + coalesce(rejected, 0)
                  AND coalesce(silver, 0) = coalesce(id_unik, 0)
                  AND coalesce(silver, 0) = coalesce(trx_gold, 0)
                  AND coalesce(rp_silver, 0) = coalesce(rp_gold, 0), 'COCOK', 'BEDA') hasil
        FROM b LEFT JOIN s USING (sesi) LEFT JOIN r USING (sesi) LEFT JOIN g USING (sesi)
        ORDER BY sesi""", 100)
    tampil("Alasan penolakan", f"""
        SELECT {sesi} sesi, alasan, count(*) jumlah FROM kantin.rejected
        GROUP BY 1, 2 ORDER BY 1, 3 DESC""", 100)


def tabel(sesi):
    tampil("Jumlah baris Bronze (seluruh sesi)", "SELECT COUNT(*) FROM kantin.bronze")
    tampil("Bronze", f"""SELECT partisi, offset, isi FROM kantin.bronze
        WHERE get_json_object(isi, '$.sesi') = '{sesi}' ORDER BY topik, partisi, offset""")
    tampil("Silver", f"""SELECT id_transaksi, waktu, waktu_masuk, kode_menu, jumlah, status, pembayaran,
        gerai, pendapatan FROM kantin.silver WHERE sesi = '{sesi}' ORDER BY topik, partisi, offset""")
    tampil("Rejected", f"""SELECT offset, id_transaksi, alasan FROM kantin.rejected
        WHERE sesi = '{sesi}' ORDER BY topik, partisi, offset""")
    tampil("Gold", f"""SELECT menit, gerai, kode_menu, pembayaran, sukses, gagal, unit, pendapatan
        FROM kantin.gold WHERE sesi = '{sesi}' ORDER BY menit, kode_menu DESC""")


def telusur(id_, sesi):
    tampil("Bronze", f"""SELECT topik, partisi, offset, waktu_kirim, waktu_masuk, isi FROM kantin.bronze
        WHERE get_json_object(isi, '$.id_transaksi') = '{id_}' AND get_json_object(isi, '$.sesi') = '{sesi}'""")
    tampil("Silver", f"""SELECT offset, waktu, kode_menu, jumlah, status, pendapatan FROM kantin.silver
        WHERE id_transaksi = '{id_}' AND sesi = '{sesi}'""")
    tampil("Rejected", f"""SELECT offset, alasan FROM kantin.rejected
        WHERE id_transaksi = '{id_}' AND sesi = '{sesi}'""")
    tampil("Gold (kelompok yang memuat ID ini)", f"""
        SELECT g.* FROM kantin.gold g JOIN kantin.silver s
          ON g.sesi = s.sesi AND g.menit = date_trunc('minute', s.waktu) AND g.gerai = s.gerai
         AND g.kode_menu = s.kode_menu AND g.pembayaran = s.pembayaran
        WHERE s.id_transaksi = '{id_}' AND s.sesi = '{sesi}'""")


def snapshot():
    tampil("Riwayat snapshot Silver", """
        SELECT snapshot_id, committed_at, operation, summary['added-records'] ditambah,
               summary['total-records'] total FROM kantin.silver.snapshots ORDER BY committed_at""", 500)
    tampil("Partisi Silver", "SELECT partition, record_count, file_count FROM kantin.silver.partitions")


def timetravel(*versi):
    if not versi:
        versi = [str(r[0]) for r in spark.sql("""SELECT snapshot_id FROM kantin.silver.snapshots
                 ORDER BY committed_at DESC LIMIT 2""").collect()][::-1]
    lama, baru = map(int, versi)
    tampil("Jumlah baris Silver per versi", f"""
        SELECT 'sebelum' versi, {lama}L snapshot_id, count(*) baris FROM kantin.silver VERSION AS OF {lama}
        UNION ALL
        SELECT 'sesudah', {baru}L, count(*) FROM kantin.silver VERSION AS OF {baru}""")
    tampil("Baris yang hanya ada di versi sesudah", f"""
        SELECT b.id_transaksi, b.sesi, b.waktu, b.pendapatan FROM kantin.silver VERSION AS OF {baru} b
        LEFT ANTI JOIN kantin.silver VERSION AS OF {lama} a
          ON a.topik = b.topik AND a.partisi = b.partisi AND a.offset = b.offset""")


def cocokkan(berkas, sesi):
    spark.read.text(berkas).createOrReplaceTempView("terkirim")
    tampil(f"ID terkirim vs Silver, sesi {sesi}", f"""
        WITH t AS (SELECT DISTINCT trim(value) id FROM terkirim),
             s AS (SELECT id_transaksi id FROM kantin.silver WHERE sesi = '{sesi}')
        SELECT (SELECT count(*) FROM t) terkirim, (SELECT count(*) FROM s) di_silver,
               (SELECT count(DISTINCT id) FROM s) unik_di_silver,
               (SELECT count(*) FROM t LEFT ANTI JOIN s USING (id)) hilang,
               (SELECT count(*) FROM s LEFT ANTI JOIN t USING (id)) tak_dikenal""")


if __name__ == "__main__":
    perintah = {f.__name__: f for f in (rekonsiliasi, tabel, telusur, snapshot, timetravel, cocokkan)}
    if len(sys.argv) < 2 or sys.argv[1] not in perintah:
        sys.exit(__doc__)
    perintah[sys.argv[1]](*sys.argv[2:])
    spark.stop()
