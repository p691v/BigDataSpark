#!/usr/bin/env bash
set -euo pipefail

columns=(
  id customer_first_name customer_last_name customer_age customer_email
  customer_country customer_postal_code customer_pet_type customer_pet_name
  customer_pet_breed seller_first_name seller_last_name seller_email
  seller_country seller_postal_code product_name product_category product_price
  product_quantity sale_date sale_customer_id sale_seller_id sale_product_id
  sale_quantity sale_total_price store_name store_location store_city store_state
  store_country store_phone store_email pet_category product_weight product_color
  product_size product_brand product_material product_description product_rating
  product_reviews product_release_date product_expiry_date supplier_name
  supplier_contact supplier_email supplier_phone supplier_address supplier_city
  supplier_country
)

column_list=$(IFS=, ; echo "${columns[*]}")

for file in /data/*.csv; do
  echo "Loading ${file}"
  psql \
    --username "${POSTGRES_USER}" \
    --dbname "${POSTGRES_DB}" \
    --set ON_ERROR_STOP=1 \
    --command "\\copy mock_data (${column_list}) FROM '${file}' WITH (FORMAT csv, HEADER true)"
done

psql \
  --username "${POSTGRES_USER}" \
  --dbname "${POSTGRES_DB}" \
  --set ON_ERROR_STOP=1 \
  --command "SELECT COUNT(*) AS loaded_rows FROM mock_data;"
