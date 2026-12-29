"""Generator transaksi otomatis (slide 30 dan 32).

Uji beban bertahap : python generator/generator.py --sesi beban_01 --tahap 10:300,50:300,100:300
Laju tetap         : python generator/generator.py --sesi coba --tahap 10:60
Simulasi satu hari : python generator/generator.py --sesi hari_01 --hari 2026-12-21 --topik kantin_harian

--tahap berisi laju(pesan/detik):durasi(detik), dipisah koma.
--rusak adalah porsi pesan yang sengaja dibuat salah atau ganda (bawaan 0).
Hasil: bukti/<sesi>_id.txt (ID valid yang diterima Kafka), bukti/<sesi>_laju.csv (jumlah per detik).
"""
import argparse
import json
import os
import random
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

WITA = timezone(timedelta(hours=8))
# Rata-rata transaksi per menit tiap jam operasional kantin (ASUMSI simulasi)
POLA_JAM = {7: 6, 8: 5, 9: 7, 10: 10, 11: 16, 12: 30, 13: 20, 14: 8, 15: 7, 16: 5}

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--sesi", required=True)
p.add_argument("--topik", default="kantin_transaksi")
p.add_argument("--tahap", default="10:60")
p.add_argument("--hari", help="YYYY-MM-DD: simulasi satu hari, dikirim secepatnya")
p.add_argument("--rusak", type=float, default=0.0)
p.add_argument("--benih", type=int, default=2026)
a = p.parse_args()

acak = random.Random(a.benih)
produser = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
                     "enable.idempotence": True, "linger.ms": 20})
per_detik, id_valid, galat = Counter(), [], []
nomor = 0


def buat(waktu):
    """Satu transaksi valid. Peluang di bawah ini adalah ASUMSI simulasi."""
    global nomor
    nomor += 1
    gerai = acak.choices("AB", [60, 40])[0]
    bayar = acak.choices(["tunai", "qris"], [45, 55])[0]
    siang = 11 <= waktu.hour <= 13
    kode = acak.choices(["M01", "M02"], [45, 55] if siang else [70, 30])[0]
    return {"id_transaksi": f"U{nomor:06d}", "waktu": waktu.isoformat(timespec="milliseconds"),
            "kode_menu": kode, "jumlah": acak.choices([1, 2, 3], [60, 30, 10])[0],
            "status": "gagal" if acak.random() < (0.08 if bayar == "qris" else 0.01) else "sukses",
            "pembayaran": bayar, "gerai": gerai,
            "kasir": acak.choice(["K01", "K02"] if gerai == "A" else ["K03", "K04"]),
            "jenis_pesanan": acak.choice(["bungkus", "makan_di_tempat"]), "sesi": a.sesi}


def kirim(t, valid=True):
    def laporan(e, _):
        if e:
            galat.append(str(e))
            return
        per_detik[int(time.time())] += 1
        if valid:
            id_valid.append(t["id_transaksi"])
    while True:
        try:
            produser.produce(a.topik, key=str(t["id_transaksi"]), value=json.dumps(t), callback=laporan)
            break
        except BufferError:      # antrean lokal penuh: tunggu sebentar
            produser.poll(0.1)
    produser.poll(0)


def kirim_dengan_gangguan(t):
    kirim(t)
    if acak.random() < a.rusak:
        jenis = acak.choice(["ganda", "negatif", "menu", "id"])
        if jenis == "ganda":
            kirim(t, valid=False)
        else:
            ubah = {"negatif": {"jumlah": -1}, "menu": {"kode_menu": "M99"}, "id": {"id_transaksi": ""}}[jenis]
            rusak = {**t, "id_transaksi": "X" + t["id_transaksi"][1:], **ubah}
            kirim(rusak, valid=False)


mulai = datetime.now(WITA)
print(f"MULAI {mulai.isoformat(timespec='seconds')} sesi={a.sesi} topik={a.topik}")
if a.hari:
    waktu = datetime.fromisoformat(a.hari).replace(tzinfo=WITA)
    for jam, laju in POLA_JAM.items():
        t = waktu.replace(hour=jam)
        while True:
            t += timedelta(seconds=acak.expovariate(laju / 60))
            if t.hour != jam:
                break
            kirim_dengan_gangguan(buat(t))
else:
    for tahap in a.tahap.split(","):
        laju, durasi = (float(x) for x in tahap.split(":"))
        awal, dibuat, sebelum = time.monotonic(), 0, len(id_valid)
        while (berjalan := time.monotonic() - awal) < durasi:
            while dibuat < berjalan * laju:       # kejar target agar laju tidak melorot
                kirim_dengan_gangguan(buat(datetime.now(WITA)))
                dibuat += 1
            produser.poll(0)
            time.sleep(0.01)
        produser.flush(10)
        print(f"{datetime.now(WITA):%H:%M:%S} tahap {laju:g}/dtk selesai: {dibuat} transaksi, "
              f"laju nyata {(len(id_valid) - sebelum) / (time.monotonic() - awal):.1f}/dtk")
sisa = produser.flush(60)
selesai = datetime.now(WITA)

os.makedirs("bukti", exist_ok=True)
with open(f"bukti/{a.sesi}_id.txt", "w") as f:
    f.write("\n".join(id_valid) + "\n")
with open(f"bukti/{a.sesi}_laju.csv", "w") as f:
    f.write("waktu,pesan_terkirim\n")
    for d in sorted(per_detik):
        f.write(f"{datetime.fromtimestamp(d, WITA):%Y-%m-%d %H:%M:%S},{per_detik[d]}\n")
print(f"SELESAI {selesai.isoformat(timespec='seconds')} pesan={sum(per_detik.values())} "
      f"valid={len(id_valid)} galat={len(galat)} belum_terkirim={sisa}")
raise SystemExit(1 if galat or sisa else 0)
