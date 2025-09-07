import dlt

#Expectations made on CustomersDS

customer_rules={
  "IDchecker":"customer_id > 0",
  "CustomerName":"customer_name is not null and customer_name != '' and customer_name NOT RLIKE '^[0-9]+$'",
  "validateRegion":"region is not null and region !=''"
}

#Customer Data Ingestion


@dlt.table(
  name = 'customer_data_stg'
)

@dlt.expect_all_or_drop(customer_rules)
def product_data_stg():
  df=spark.readStream.table('dlt_learn.source.customers')
  return df

