WITH dedup AS (
  SELECT
    *,
    brandId AS brand_id
  FROM `marketplace-tracker-513006.daily_astro.master_astro`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY scrape_date, location_id, product_id
    ORDER BY selling_price
  ) = 1
),
map AS (
  SELECT
    SAFE_CAST(brand_id AS INT64)   AS map_brand_id,
    SAFE_CAST(product_id AS INT64) AS map_product_id,
    brand    AS brand_mapping,
    kategori AS kategori_mapping,
    type     AS type_mapping
  FROM `marketplace-tracker-513006.mapping.mapping-brand-kategori`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY SAFE_CAST(brand_id AS INT64), SAFE_CAST(product_id AS INT64)
    ORDER BY brand
  ) = 1
)
SELECT
  d.*,
  m.brand_mapping    AS brand,
  m.kategori_mapping AS kategori,
  m.type_mapping     AS brand_type
FROM dedup d
LEFT JOIN map m
  ON d.brand_id = m.map_brand_id
 AND d.product_id = m.map_product_id
