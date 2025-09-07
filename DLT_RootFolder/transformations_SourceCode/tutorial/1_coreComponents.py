
'''
import dlt
# Creating Streaming Table 

#decorator in Python

@dlt.table(
  name="first_streaming_table" #table creation
)

def first_streaming_table():
    
    df=spark.readStream.table("dlt_learn.source.orders")
    return df


# MV data query will be stored

# Creating MV 

@dlt.table(
    name="first_mat_view"
)

def first_mat_view():
    
    df=spark.read.table("dlt_learn.source.orders")
    return df


# Create Batch View

@dlt.view(
    name="first_batch_view"
)

def first_batch_view():
    
    df=spark.read.table("dlt_learn.source.orders") 
    return df
    


   #Create Streaming View

@dlt.view(
    name="first_streaming_view"
)   
def first_streaming_view():
    
    df=spark.readStream.table("dlt_learn.source.orders")
    return df

'''
