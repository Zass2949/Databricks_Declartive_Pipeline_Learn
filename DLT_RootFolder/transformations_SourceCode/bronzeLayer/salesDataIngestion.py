# We can create empty streaming table in dBricks

# Append flow on top of sources east n west region sales

import dlt

#Expectations on Streaming table

sales_rules={
    "idChecker":"sales_id > 0"
}


dlt.create_streaming_table(
    name = 'Append_Sales_Data_Stg', # Empty StreamingTable
    expect_all_or_drop=sales_rules
)

# Creating East Sales Flow

@dlt.append_flow(target='Append_Sales_Data_Stg')

def east_sales():
    df=spark.readStream.table('dlt_learn.source.sales_east')
    return df

# Creating West Sales Flow

@dlt.append_flow(target='Append_Sales_Data_Stg')
def west_sales():
    df=spark.readStream.table('dlt_learn.source.sales_west')
    return df





