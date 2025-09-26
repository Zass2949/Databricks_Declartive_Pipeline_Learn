import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *



@dlt.table(
    name="stageBookings"
)

# It will load incrementally
def stageBookings():

    df= spark.readStream.format("delta")\
        .load(f"/Volumes/workspace/bronze/bronzevolume/Bookings/Data/")

    return df


@dlt.view(
    name="transBookings"
)

# It will load incrementally
def transBookings():
    df= spark.readStream.table("stageBookings") 
    df= df.withColumn("amount", col("amount").cast(DoubleType())) \
        .withColumn("ModifiedDate", current_timestamp())\
        .withColumn("booking_date", to_date(col("booking_date")))\
        .drop("_rescued_data")
    return df


checkID={
    "checkID" : "booking_id is not null",
    "checkPassengerID":"passenger_id is not null"
}


@dlt.table(
    name="silverBookings"
)

@dlt.expect_all_or_fail(checkID)

def silverBookings():
    df= spark.readStream.table("transBookings")
    return df

#############

#flights data

@dlt.view(
    name = "transFlights"
)

def transFlights():
    df = spark.readStream.format("delta")\
    .load("/Volumes/workspace/bronze/bronzevolume/Flights/Data/")
    df= df.withColumn("ModifiedDate", current_timestamp())\
        .drop("_rescued_data")
    return df


dlt.create_streaming_table("silver_flight") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_flight",
  source = "transFlights",
  keys = ["flight_id"],
  sequence_by = col("ModifiedDate"),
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
    df= df.withColumn("ModifiedDate", current_timestamp())\
        .drop("_rescued_data")
    return df
  

dlt.create_streaming_table("silver_customers") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_customers",
  source = "transCustomers",
  keys = ["passenger_id"],
  sequence_by = col("ModifiedDate"),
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
    df= df.withColumn("ModifiedDate", current_timestamp())\
        .drop("_rescued_data")
    return df
  

dlt.create_streaming_table("silver_airports") #creating blank table

dlt.create_auto_cdc_flow(
  target = "silver_airports",
  source = "transAirports",
  keys = ["airport_id"],
  sequence_by = col("ModifiedDate"),
  stored_as_scd_type = 1
)


### Silver Business View


@dlt.table(
    name = 'silverBusiness'
)

def silverBusiness():
    df = dlt.readStream("silverBookings")\
        .join(dlt.readStream("silver_customers"),["passenger_id"])\
        .join(dlt.readStream("silver_airports"),["airport_id"])\
        .join(dlt.readStream("silver_flight"),["flight_id"])\
        .drop("ModifiedDate")

    return df
