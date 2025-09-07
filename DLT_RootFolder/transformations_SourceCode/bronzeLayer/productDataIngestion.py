import dlt

#Product expectaions

product_rules={
  "IDchecker":"product_id > 0",
  "productName":"product_name is not null and product_name != '' and product_name NOT RLIKE '^[0-9]+$'",
  "priceChecker":"product_price is not null and product_price !=''"
}

#Product Data Ingestion

@dlt.table(
  name = 'product_data_stg'
)
@dlt.expect_all(product_rules)
def product_data_stg():
  df=spark.readStream.table('dlt_learn.source.products')
  return df

