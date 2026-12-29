"""Siapkan Metabase otomatis: akun lokal, koneksi ClickHouse, 5 indikator, 5 grafik, 2 filter, 1 peringatan.

Aman dijalankan ulang: dashboard lama dengan nama yang sama diarsipkan lalu dibuat lagi.
"""
import json
import os
import urllib.error
import urllib.request

URL = os.environ["METABASE_URL"]
EMAIL, SANDI = os.environ["METABASE_ADMIN_EMAIL"], os.environ["METABASE_ADMIN_PASSWORD"]
NAMA = "Penjualan Kantin Kampus"
BATAS_GAGAL = 10  # persen
token = None


def api(metode, jalur, isi=None):
    r = urllib.request.Request(URL + "/api" + jalur, method=metode,
                               data=None if isi is None else json.dumps(isi).encode(),
                               headers={"Content-Type": "application/json",
                                        **({"X-Metabase-Session": token} if token else {})})
    try:
        with urllib.request.urlopen(r, timeout=120) as j:
            teks = j.read()
            return json.loads(teks) if teks else None
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{metode} {jalur} -> {e.code}: {e.read().decode()[:500]}")


prop = api("GET", "/session/properties")
if not prop.get("has-user-setup"):
    token = api("POST", "/setup", {
        "token": prop["setup-token"],
        "user": {"email": EMAIL, "password": SANDI, "first_name": "Admin", "last_name": "Kantin", "site_name": "Kantin"},
        "prefs": {"site_name": "Kantin Kampus", "site_locale": "id", "allow_tracking": False}})["id"]
else:
    token = api("POST", "/session", {"username": EMAIL, "password": SANDI})["id"]
api("PUT", "/setting/report-timezone", {"value": "Asia/Makassar"})

db = next((d for d in api("GET", "/database")["data"] if d["engine"] == "clickhouse"), None)
if not db:
    db = api("POST", "/database", {"engine": "clickhouse", "name": "ClickHouse Kantin", "details": {
        "host": "clickhouse", "port": 8123, "dbname": "kantin", "user": "dashboard_pembaca",
        "password": os.environ["CLICKHOUSE_DASHBOARD_PASSWORD"], "ssl": False}})

for d in api("GET", "/dashboard"):
    if d["name"] == NAMA:
        for dc in api("GET", f"/dashboard/{d['id']}")["dashcards"]:
            if dc.get("card_id"):
                api("PUT", f"/card/{dc['card_id']}", {"archived": True})
        api("PUT", f"/dashboard/{d['id']}", {"archived": True})

FILTER = "FROM kantin.v_penjualan WHERE 1 = 1 [[AND sesi = {{sesi}}]] [[AND gerai = {{gerai}}]]"


def kartu(nama, sql, tampilan, setelan=None, berfilter=True):
    tag = {k: {"id": f"tag-{k}", "name": k, "display-name": k.capitalize(), "type": "text"}
           for k in ("sesi", "gerai")} if berfilter else {}
    return api("POST", "/card", {
        "name": nama, "display": tampilan, "visualization_settings": {**({"scalar.compact_primary_number": False} if tampilan == "scalar" else {}),
                                                              **(setelan or {})},
        "dataset_query": {"type": "native", "database": db["id"],
                          "native": {"query": sql, "template-tags": tag}}})["id"]


def grafik(x, y, judul_x, judul_y, **lain):
    return {"graph.dimensions": [x], "graph.metrics": [y], "graph.x_axis.title_text": judul_x,
            "graph.y_axis.title_text": judul_y, "graph.show_values": True, **lain}


rupiah = {"column_settings": {'["name","pendapatan"]': {"prefix": "Rp", "number_separators": ",."}}}
angka = {"column_settings": {'["name","nilai"]': {"number_separators": ",."}}}

# (id kartu, kolom, baris, lebar, tinggi) pada kisi 24 kolom
susunan = [
    (kartu("Peringatan pembayaran gagal", f"""SELECT multiIf(sum(sukses + gagal) = 0, 'Belum ada data',
  100 * sum(gagal) / sum(sukses + gagal) > {BATAS_GAGAL},
  concat('⚠️ WASPADA: ', toString(round(100 * sum(gagal) / sum(sukses + gagal), 2)), '% pembayaran gagal (batas {BATAS_GAGAL}%)'),
  concat('✅ AMAN: ', toString(round(100 * sum(gagal) / sum(sukses + gagal), 2)), '% pembayaran gagal (batas {BATAS_GAGAL}%)')) AS status
{FILTER}""", "scalar"), 0, 0, 24, 3),
    (kartu("Transaksi valid", f"SELECT sum(sukses + gagal) AS nilai {FILTER}", "scalar", angka), 0, 3, 5, 3),
    (kartu("Pembayaran sukses", f"SELECT sum(sukses) AS nilai {FILTER}", "scalar", angka), 5, 3, 5, 3),
    (kartu("Barang terjual", f"SELECT sum(unit) AS nilai {FILTER}", "scalar", angka), 10, 3, 4, 3),
    (kartu("Pendapatan", f"SELECT sum(pendapatan) AS pendapatan {FILTER}", "scalar", rupiah), 14, 3, 6, 3),
    (kartu("Persentase gagal", f"SELECT round(100 * sum(gagal) / nullIf(sum(sukses + gagal), 0), 2) AS nilai {FILTER}",
           "scalar", {"column_settings": {'["name","nilai"]': {"suffix": "%", "number_separators": ",.", "decimals": 2}}}),
     20, 3, 4, 3),
    (kartu("Pendapatan per menit (Rp)", f"SELECT menit, sum(pendapatan) AS pendapatan {FILTER} GROUP BY menit ORDER BY menit",
           "line", {**grafik("menit", "pendapatan", "Waktu transaksi (WITA)", "Pendapatan (Rp)"),
                    "graph.show_values": False, "column_settings": {
                        **rupiah["column_settings"], '["name","menit"]': {"time_style": "HH:mm", "date_style": "D MMMM, YYYY"}}}), 0, 6, 24, 7),
    (kartu("Unit terjual per menu", f"SELECT nama_menu, sum(unit) AS unit {FILTER} GROUP BY nama_menu ORDER BY unit DESC",
           "bar", grafik("nama_menu", "unit", "Menu", "Unit terjual")), 0, 13, 12, 6),
    (kartu("Status pembayaran", f"""SELECT s.1 AS status, sum(s.2) AS transaksi
FROM (SELECT arrayJoin([('sukses', sukses), ('gagal', gagal)]) AS s {FILTER}) GROUP BY status ORDER BY status DESC""",
           "pie", {"pie.dimension": "status", "pie.metric": "transaksi", "pie.show_legend": True,
                   "pie.percent_visibility": "legend",
                   "pie.colors": {"sukses": "#00756F", "gagal": "#D9534F"}}), 12, 13, 12, 6),
    (kartu("Pendapatan per gerai (Rp)", f"SELECT gerai, sum(pendapatan) AS pendapatan {FILTER} GROUP BY gerai ORDER BY gerai",
           "bar", {**grafik("gerai", "pendapatan", "Gerai", "Pendapatan (Rp, M = juta)"), "graph.label_value_formatting": "full", **rupiah}), 0, 19, 12, 6),
    (kartu("Transaksi valid per cara bayar",
           f"SELECT pembayaran, sum(sukses + gagal) AS transaksi {FILTER} GROUP BY pembayaran ORDER BY transaksi DESC",
           "bar", grafik("pembayaran", "transaksi", "Cara bayar", "Transaksi valid")), 12, 19, 12, 6),
]
# Kartu pembantu: isi pilihan filter, selalu mengikuti data terbaru
pilihan = {k: kartu(f"Pilihan filter {k}", f"SELECT DISTINCT {k} FROM kantin.v_penjualan ORDER BY {k}", "table",
                    berfilter=False) for k in ("sesi", "gerai")}

parameter = [{"id": f"filter_{k}", "name": k.capitalize(), "slug": k, "type": "string/=", "sectionId": "string",
              "isMultiSelect": False, "values_query_type": "list", "values_source_type": "card",
              "values_source_config": {"card_id": pilihan[k],
                                       "value_field": ["field", k, {"base-type": "type/Text"}]},
              **({"default": ["latihan"]} if k == "sesi" else {})} for k in ("sesi", "gerai")]
dash = api("POST", "/dashboard", {"name": NAMA, "description": "Sumber: kantin.v_penjualan di ClickHouse. Waktu WITA."})
api("PUT", f"/dashboard/{dash['id']}", {"parameters": parameter, "width": "full", "dashcards": [
    {"id": -i, "card_id": c, "col": x, "row": y, "size_x": w, "size_y": h, "visualization_settings": {},
     "parameter_mappings": [{"parameter_id": f"filter_{k}", "card_id": c, "target": ["variable", ["template-tag", k]]}
                            for k in ("sesi", "gerai")]}
    for i, (c, x, y, w, h) in enumerate(susunan, 1)]})

alamat = f"http://localhost:3000/dashboard/{dash['id']}?sesi=latihan#refresh=10"
with open("dashboard/ALAMAT.txt", "w") as f:
    f.write(alamat + "\n")
print("Dashboard siap:", alamat)
