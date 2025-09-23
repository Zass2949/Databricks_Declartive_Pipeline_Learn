import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dlt.view(
    name = "transFlights"
)

def transFlights():
    df = spark.readStream.format("delta")\
    .load("/Volumes/workspace/bronze/bronzevolume/Flights/Data/")

    return df

import dlt
from pyspark.sql.functions import col, expr



dlt.create_streaming_table("silver_flight") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_flight",
  source = "transFlights",
  keys = ["flight_id"],
  sequence_by = col("flight_id"),
  stored_as_scd_type = 1
)



###############################

### Customer Data Handling

@dlt.view(
    name = "transCustomers"
)

def transCustomers():
    df = spark.readStream.format("delta")\
    .load("/Volumes/workspace/bronze/bronzevolume/Customers/Data/")

    return df
  

dlt.create_streaming_table("silver_customers") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_customers",
  source = "transCustomers",
  keys = ["passenger_id"],
  sequence_by = col("passenger_id"),
  stored_as_scd_type = 1
)


######## 

### Airports Data


@dlt.view(
    name = "transAirports"
)

def transAirports():
    df = spark.readStream.format("delta")\
    .load("/Volumes/workspace/bronze/bronzevolume/Airports/Data/")

    return df
  

dlt.create_streaming_table("silver_airports") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_airports",
  source = "transAirports",
  keys = ["airport_id"],
  sequence_by = col("airport_id"),
  stored_as_scd_type = 1
)


