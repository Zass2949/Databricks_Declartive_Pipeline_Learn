'''
import dlt 
from pyspark.sql.functions import col, lower 


Creating an e2e basic pipeline 

# Stage Area
@dlt.table(
  name="stagingOrders"
)

def stagingOrders():
  df= spark.readStream.table("dlt_learn.source.orders")
  return df

#Create Transform Area

@dlt.view(
  name="transformedOrders"
)

def transformedOrders():
  df= spark.readStream.table("stagingOrders")
  df=df.withColumnsRenamed({"ORDER_ID":"order_id","ORDER_DATE":"order_date","CUSTOMER_ID":"customer_id","ORDER_STATUS":"order_status"})
  df=df.withColumn("order_status",lower(col('order_status')))
  display (df)


@dlt.table(
  name="aggregatedOrders"
)

def aggregatedOrders():
  df= spark.readStream.table("transformedOrders")
  df=df.groupBy("order_status").count()
  return df

  '''