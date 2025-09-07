# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC select * from dlt_learn.source.orders;
# MAGIC
# MAGIC /*
# MAGIC select order_status,
# MAGIC sum(case when order_status='COMPLETED' then 1 else 0 end) as Completed,
# MAGIC sum(case when order_status='PENDING' then 1 else 0 end) as Pending,
# MAGIC sum(case when order_status='PROCESSED' then 1 else 0 end) as Processed,
# MAGIC sum(case when order_status='SHIPPED' then 1 else 0 end) as Shipped
# MAGIC from dlt_learn.source.orders group by order_status */

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC use dlt_learn.source;
# MAGIC show tables;
# MAGIC -- select * from sales_east

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC describe dlt_learn.source.sales_east -- group by region

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from dlt_learn.source.sales_east
# MAGIC union all
# MAGIC select * from dlt_learn.source.sales_west
