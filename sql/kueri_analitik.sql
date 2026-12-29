-- Lima kueri analitik ClickHouse. Ganti nilai param_sesi untuk sesi lain.
-- Jalankan: ./kantin.sh kueri hari_01

-- K1. Ringkasan indikator (KPI)
SELECT sum(sukses + gagal) AS transaksi_valid, sum(sukses) AS pembayaran_sukses,
       sum(unit) AS barang_terjual, sum(pendapatan) AS pendapatan_rp,
       round(100 * sum(gagal) / sum(sukses + gagal), 2) AS persen_gagal
FROM kantin.penjualan FINAL WHERE sesi = {sesi:String};

-- K2. Penjualan per jam: kapan kantin paling sibuk?
SELECT toHour(menit) AS jam, sum(sukses) AS trx_sukses, sum(unit) AS unit, sum(pendapatan) AS pendapatan_rp
FROM kantin.penjualan FINAL WHERE sesi = {sesi:String}
GROUP BY jam ORDER BY jam;

-- K3. Pertanyaan pemilik: berapa gelas es teh terjual saat jam istirahat (12.00-12.59)?
SELECT m.nama_menu AS menu, sumIf(p.unit, toHour(p.menit) = 12) AS unit_jam_istirahat,
       sum(p.unit) AS unit_total, round(100 * unit_jam_istirahat / unit_total, 1) AS persen_istirahat,
       sum(p.pendapatan) AS pendapatan_rp
FROM (SELECT * FROM kantin.penjualan FINAL WHERE sesi = {sesi:String}) AS p
JOIN (SELECT * FROM kantin.menu FINAL) AS m ON p.kode_menu = m.kode_menu
GROUP BY menu ORDER BY menu;

-- K4. Kinerja tiap gerai
SELECT gerai, sum(sukses) AS trx_sukses, sum(unit) AS unit, sum(pendapatan) AS pendapatan_rp,
       round(100 * sum(pendapatan) / sum(sum(pendapatan)) OVER (), 1) AS porsi_persen,
       round(sum(pendapatan) / sum(sukses)) AS rata_rata_per_transaksi_rp
FROM kantin.penjualan FINAL WHERE sesi = {sesi:String}
GROUP BY gerai ORDER BY gerai;

-- K5. Keandalan cara bayar
SELECT pembayaran, sum(sukses + gagal) AS transaksi_valid, sum(gagal) AS trx_gagal,
       round(100 * sum(gagal) / sum(sukses + gagal), 2) AS persen_gagal
FROM kantin.penjualan FINAL WHERE sesi = {sesi:String}
GROUP BY pembayaran ORDER BY persen_gagal DESC;
