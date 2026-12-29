"""Kirim berkas JSONL ke Kafka, satu baris = satu pesan, urut.

Contoh: python generator/kirim.py data/transaksi.jsonl kantin_uji
"""
import json
import os
import sys

from confluent_kafka import Producer

berkas, topik = sys.argv[1], sys.argv[2]
gagal = []


def laporan(galat, p):
    if galat:
        gagal.append(galat)
        print("GAGAL:", galat)
    else:
        print(f"terkirim {topik} partisi={p.partition()} offset={p.offset()} id={json.loads(p.value())['id_transaksi']}")


produser = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "enable.idempotence": True})
with open(berkas) as f:
    for baris in f:
        if baris.strip():
            produser.produce(topik, key=json.loads(baris)["id_transaksi"], value=baris.strip(), callback=laporan)
sisa = produser.flush(30)
sys.exit(1 if gagal or sisa else 0)
