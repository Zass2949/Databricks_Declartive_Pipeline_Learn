import dlt
from pyspark.sql.functions import *

'''
    We're using Sales table data to work in Silver by crearting view as source of our silver layer not directly using sales data.
'''

 # Creating Destination SilverLayer

dlt.create_streaming_table(
     name='salesEnrichedData'
 )

#Transformation of Data

@dlt.view(
    name = 'vw_salesSTGtranfrom'
)
def vw_salesSTGtranfrom():
    df=spark.readStream.table('append_sales_data_stg')
    df = df.withColumn("Total_Amount", col('amount') * col('quantity'))
    return df

# view is source now - add view in b/w to perform transformation we need it.

#Creating Auto CDC Flow

dlt.create_auto_cdc_flow(
  target = "salesEnrichedData",
  source = "vw_salesSTGtranfrom",
  keys = ["sales_id"],
  sequence_by = "sale_timestamps",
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

