#Type 2Ty#####sfldksljklsdfjksfjikjhimport dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

'''
    We're using Customer table data to work in Silver by crearting view as source of our silver layer not directly using sales data.
'''

 # Creating Destination SilverLayer

dlt.create_streaming_table(
     name='customerEnrichedData'
 )

#Transformation of Data

@dlt.view(
    name = 'vw_customerSTGtranfrom'
)
def vw_customerSTGtranfrom():
    df=spark.readStream.table('customer_data_stg')
    df = df.withColumn('customer_name', upper(col('customer_name')))
    return df

# view is source now - add view in b/w to perform transformation we need it.

#Creating Auto CDC Flow

dlt.create_auto_cdc_flow(
  target = "customerEnrichedData",
  source = "vw_customerSTGtranfrom",
  keys = ["customer_id"],
  sequence_by = "last_updated",
  ignore_null_updates = False,
  apply_as_deletes = None,
  apply_as_truncates = None,
  column_list = None,
  except_column_list = None,
  stored_as_scd_type = 1,
  track_history_column_list = None,
  track_history_except_column_list = None,
  name = None,
  once = False
)


#Creating silver view for gold Layer


''' > SCD Type 1: Overwrites old data with new data (no history kept).

 > SCD Type 2: Keeps full historical data by creating multiple records with timestamps (Start and End) by appending new changed data for which we can add flag cols

 > SCD Type 3: Stores limited historical data by preserving previous values in separate columns. '''

