SELECT
  scrape_date,
  CAST(product_id AS STRING) AS product_id,
  product_name,
  pack_size,
  CAST(brand_id AS STRING) AS brand_id,
  brand,
  kategori,
  brand_type AS grup,   -- ASUMSI: kolom "type" di mapping berisi Godrej / kompetitor
  normal_price,
  discount_price,
  selling_price,
  discount_pct,
  discount_pct_calc,
  stock
FROM `marketplace-tracker-513006.daily_astro.v_master`
