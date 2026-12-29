CREATE DATABASE IF NOT EXISTS kantin;

-- Tabel referensi harga (diisi Spark dari data/menu.csv)
CREATE TABLE IF NOT EXISTS kantin.menu
(
    kode_menu    LowCardinality(String),
    nama_menu    String,
    kategori     LowCardinality(String),
    harga_satuan UInt32
)
ENGINE = ReplacingMergeTree
ORDER BY kode_menu;

-- Salinan Gold. Satu baris = sesi x menit x gerai x menu x cara bayar.
-- Spark mengirim TOTAL LENGKAP per kunci; baris dengan versi tertinggi yang berlaku.
CREATE TABLE IF NOT EXISTS kantin.penjualan
(
    sesi        LowCardinality(String),
    menit       DateTime('Asia/Makassar'),
    gerai       LowCardinality(String),
    kode_menu   LowCardinality(String),
    pembayaran  LowCardinality(String),
    sukses      UInt64,
    gagal       UInt64,
    unit        UInt64,
    pendapatan  UInt64,
    versi       UInt64
)
ENGINE = ReplacingMergeTree(versi)
PARTITION BY toYYYYMM(menit)
ORDER BY (sesi, menit, gerai, kode_menu, pembayaran);

-- Catatan setiap micro-batch: dipakai mengukur latensi dan laju proses
CREATE TABLE IF NOT EXISTS kantin.metrik_batch
(
    selesai        DateTime64(3, 'Asia/Makassar'),
    batch_id       UInt64,
    pesan          UInt32,
    silver         UInt32,
    rejected       UInt32,
    durasi_ms      UInt32,
    latensi_rata_ms UInt32,
    latensi_maks_ms UInt32
)
ENGINE = MergeTree
ORDER BY selesai;

-- Sumber semua grafik dashboard
CREATE VIEW IF NOT EXISTS kantin.v_penjualan AS
SELECT p.sesi AS sesi, p.menit AS menit, p.gerai AS gerai, p.kode_menu AS kode_menu,
       m.nama_menu AS nama_menu, p.pembayaran AS pembayaran,
       p.sukses AS sukses, p.gagal AS gagal, p.unit AS unit, p.pendapatan AS pendapatan
FROM (SELECT * FROM kantin.penjualan FINAL) AS p
LEFT JOIN (SELECT * FROM kantin.menu FINAL) AS m ON p.kode_menu = m.kode_menu;
