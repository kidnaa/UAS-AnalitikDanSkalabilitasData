"""Ubah CSV contoh dari dosen menjadi menu.csv, transaksi.jsonl, dan tambahan.jsonl.

CSV hanya punya 5 kolom (transaction_id, event_time, amount, category, payment_method)
dan memuat 8 usaha. Yang dipakai hanya baris Kantin (awalan KAN-).
 - waktu   : UTC diubah ke WITA (04:00:10Z -> 12:00:10+08:00)
 - jumlah  : amount / harga_satuan (harga dari slide 15)
 - gerai, kasir, jenis_pesanan, sesi : tidak ada di CSV, diisi nilai contoh dari slide 16
"""
import csv
import json
from datetime import datetime, timedelta, timezone

WITA = timezone(timedelta(hours=8))
MENU = [("M01", "Es teh", "Minuman", 5000), ("M02", "Nasi goreng", "Makanan", 15000)]
per_nama = {m[1]: m for m in MENU}

with open("data/menu.csv", "w", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["kode_menu", "nama_menu", "kategori", "harga_satuan"])
    w.writerows(MENU)


def pesan(id_, waktu, kode, jumlah, status="sukses", bayar="tunai", gerai="A", kasir="K01"):
    return {"id_transaksi": id_, "waktu": waktu, "kode_menu": kode, "jumlah": jumlah,
            "status": status, "pembayaran": bayar, "gerai": gerai, "kasir": kasir,
            "jenis_pesanan": "bungkus", "sesi": "latihan"}


dari_csv = []
with open("data/sumber/transaksi_contoh.csv", encoding="utf-8-sig") as f:
    for b in csv.DictReader(f):
        if not b["transaction_id"].startswith("KAN-"):
            continue
        kode, _, _, harga = per_nama[b["category"]]
        jumlah, sisa = divmod(int(b["amount"]), harga)
        assert sisa == 0, f"amount tidak habis dibagi harga: {b}"
        waktu = datetime.fromisoformat(b["event_time"].replace("Z", "+00:00")).astimezone(WITA)
        dari_csv.append(pesan(b["transaction_id"].removeprefix("KAN-"), waktu.isoformat(), kode, jumlah))

t001, t002 = dari_csv
hari = t001["waktu"][:10]
latihan = [t001, t002, t001,                                                    # salinan persis
           pesan("T003", f"{hari}T12:01:15+08:00", "M01", -1),                  # jumlah salah
           pesan("T004", f"{hari}T12:01:20+08:00", "M01", 1, "gagal", "qris")]  # pembayaran gagal
tambahan = [pesan("T005", f"{hari}T12:02:00+08:00", "M01", 1, gerai="B", kasir="K02")]

# Uji data terlambat (slide 23), sesi terpisah
telat = [pesan("L001", f"{hari}T12:00:10+08:00", "M01", 1), pesan("L002", f"{hari}T12:01:05+08:00", "M02", 1),
         pesan("L003", f"{hari}T12:00:50+08:00", "M01", 2),   # telat 15 detik: masih diterima
         pesan("L004", f"{hari}T12:05:00+08:00", "M02", 1),   # memajukan waktu terbaru
         pesan("L005", f"{hari}T12:00:55+08:00", "M01", 3)]   # telat 4 menit lebih: ditolak
for p in telat:
    p["sesi"] = "uji_telat"


def simpan(nama, isi):
    with open(f"data/{nama}", "w") as f:
        f.writelines(json.dumps(p, ensure_ascii=False) + "\n" for p in isi)
    print(f"data/{nama}: {len(isi)} pesan")


simpan("transaksi.jsonl", latihan)
simpan("tambahan.jsonl", tambahan)
simpan("telat_1_awal.jsonl", telat[:2])
simpan("telat_2_dalam_batas.jsonl", telat[2:3])
simpan("telat_3_maju.jsonl", telat[3:4])
simpan("telat_4_luar_batas.jsonl", telat[4:])
