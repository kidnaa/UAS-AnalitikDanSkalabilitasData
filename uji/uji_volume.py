"""Uji volume ClickHouse (slide 31): 100 ribu, 500 ribu, dan 1 juta baris.

Tabel uji memakai struktur yang sama dengan kantin.penjualan. Tiap baris punya kunci
unik (menit x gerai x menu x cara bayar), jadi ReplacingMergeTree tidak menghapusnya.
Tiap kueri: satu kali pemanasan (cache hangat), lalu tiga kali diukur; dilaporkan mediannya.
Angka waktu, CPU, dan RAM diambil dari system.query_log.
"""
import csv
import json
import os
import statistics
import time
import urllib.parse
import urllib.request
import uuid

KUERI = {
    "per_jam": "SELECT toHour(menit) j, sum(sukses), sum(unit), sum(pendapatan) FROM {t} FINAL GROUP BY j ORDER BY j",
    "per_menu_gerai": "SELECT kode_menu, gerai, sum(unit), sum(pendapatan) FROM {t} FINAL GROUP BY 1, 2 ORDER BY 1, 2",
    "persen_gagal": "SELECT pembayaran, 100 * sum(gagal) / sum(sukses + gagal) FROM {t} FINAL GROUP BY 1 ORDER BY 1",
}


def ch(sql, **param):
    alamat = os.environ["CLICKHOUSE_URL"] + "/?" + urllib.parse.urlencode(param)
    r = urllib.request.Request(alamat, data=sql.encode(), headers={
        "X-ClickHouse-User": "admin", "X-ClickHouse-Key": os.environ["CLICKHOUSE_ADMIN_PASSWORD"]})
    with urllib.request.urlopen(r, timeout=300) as jawab:
        return jawab.read().decode().strip()


print(f"Perangkat: {os.cpu_count()} CPU untuk Docker; batas RAM ClickHouse",
      ch("SELECT value FROM system.server_settings WHERE name = 'max_server_memory_usage'"), "byte")
hasil = []
for ukuran in (100_000, 500_000, 1_000_000):
    t = f"kantin.uji_volume_{ukuran}"
    ch(f"DROP TABLE IF EXISTS {t} SYNC")
    ch(f"CREATE TABLE {t} AS kantin.penjualan")
    mulai = time.perf_counter()
    # 8 kombinasi per menit: bit nomor menentukan gerai, menu, dan cara bayar
    ch(f"""INSERT INTO {t}
        SELECT 'volume', toDateTime('2026-01-01 07:00:00', 'Asia/Makassar') + intDiv(number, 8) * 60,
               ['A','B'][1 + number % 2], ['M01','M02'][1 + intDiv(number, 2) % 2],
               ['tunai','qris'][1 + intDiv(number, 4) % 2],
               1 + cityHash64(number) % 5 AS s, cityHash64(number, 1) % 20 = 0, s + cityHash64(number, 2) % 4 AS u,
               u * if(intDiv(number, 2) % 2 = 0, 5000, 15000), 1
        FROM numbers({ukuran})""")
    muat = time.perf_counter() - mulai
    baris = int(ch(f"SELECT count() FROM {t} FINAL"))
    print(f"{t}: {baris} baris masuk dalam {muat:.1f} detik")
    for nama, sql in KUERI.items():
        ch(sql.format(t=t))  # pemanasan
        id_ = [str(uuid.uuid4()) for _ in range(3)]
        for i in id_:
            ch(sql.format(t=t), query_id=i)
        ch("SYSTEM FLUSH LOGS")
        log = [json.loads(b) for b in ch(f"""
            SELECT query_duration_ms ms, memory_usage / 1048576 mb,
                   100 * ProfileEvents['OSCPUVirtualTimeMicroseconds'] / 1000 / greatest(query_duration_ms, 1) cpu
            FROM system.query_log WHERE type = 'QueryFinish' AND query_id IN ({','.join(repr(i) for i in id_)})
            FORMAT JSONEachRow""").splitlines()]
        assert len(log) == 3, "query_log belum lengkap"
        med = {k: statistics.median(float(b[k]) for b in log) for k in ("ms", "mb", "cpu")}
        hasil.append({"baris": baris, "kueri": nama, "percobaan_ms": "/".join(str(b["ms"]) for b in log),
                      "median_ms": round(med["ms"]), "cpu_persen": round(med["cpu"]), "ram_mb": round(med["mb"], 1),
                      "target_1000ms": "LULUS" if med["ms"] < 1000 else "GAGAL"})
        print(hasil[-1])

with open("bukti/uji_volume.csv", "w", newline="") as f:
    w = csv.DictWriter(f, hasil[0], lineterminator="\n")
    w.writeheader()
    w.writerows(hasil)
print("Tersimpan: bukti/uji_volume.csv (CPU 100% = satu inti penuh)")
