import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

'''
    We're using Produc table data to work in Silver by crearting view as source of our silver layer not directly using sales data.
'''

 # Creating Destination SilverLayer

dlt.create_streaming_table(
     name='productEnrichedData'
 )

#Transformation of Data

@dlt.view(
    name = 'vw_productSTGtranfrom'
)
def vw_productSTGtranfrom():
    df=spark.readStream.table('product_data_stg')
    df=df.withColumn('product_price',col('product_price').cast(IntegerType()))
    return df

# view is source now - add view in b/w to perform transformation we need it.

#Creating Auto CDC Flow

dlt.create_auto_cdc_flow(
  target = "productEnrichedData",
  source = "vw_productSTGtranfrom",
  keys = ["product_id"],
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

