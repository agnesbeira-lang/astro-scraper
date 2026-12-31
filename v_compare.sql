SELECT
  scrape_date,
  CAST(product_id AS STRING) AS product_id,
  product_name,
  pack_size,
  CAST(brand_id AS STRING) AS brand_id,
  IF(LOWER(product_name) LIKE '%autosol%', 'AUTOSOL', brand) AS brand,
  IF(LOWER(product_name) LIKE '%autosol%', 'AUTO CARE', kategori) AS kategori,
  IF(LOWER(product_name) LIKE '%autosol%', 'Godrej', brand_type) AS grup,
  normal_price,
  discount_price,
  selling_price,
  discount_pct_calc AS discount_pct,
  discount_pct_calc,
  CAST(NULL AS INT64) AS stock
FROM `marketplace-tracker-513006.daily_astro.v_master`
