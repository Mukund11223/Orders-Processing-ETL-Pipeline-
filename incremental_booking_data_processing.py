# Databricks notebook source
dbutils.fs.ls("dbfs:/DataEngineering/customers_daily_data")

# COMMAND ----------

from pyspark.sql.functions import *
import os
from delta.tables import DeltaTable
from pydeequ.checks import Check , CheckLevel
from pydeequ.verification import VerificationSuite,VerificationResult 

## print the version of the spark mentioned in the env variables 
print(os.environ['SPARK_VERSION'])

## get the job parameters from the data bricks that will trigger the spark notebook
date_str=dbutils.widgets.get("current_date")
#date_str="2024-07-25"
## define file paths based on the date parameter
bookings_data=f"dbfs:/DataEngineering/bookings_daily_data/bookings_{date_str}.csv"
customers_data=f"dbfs:/DataEngineering/customers_daily_data/customers_{date_str}.csv"

## read the bookings data
bookings_df=spark.read \
    .format('csv') \
    .option('inferschema','true') \
    .option('multiline','true') \
    .option('header','true') \
    .option('quote','\"') \
    .load(bookings_data)

print(bookings_df.printSchema())

## read the customers data
customers_df=spark.read.format('csv') \
    .option('header','true') \
    .option('inferschema','true') \
    .option('multiline','true') \
    .option('quote','\"') \
    .load(customers_data)

print(customers_df.printSchema())

## data quality checks on bookings data
#(spark_session: SparkSession, level: CheckLevel, description: str)
## meaning it should have atleast one row (hasSize)
bookings_check = Check(spark,CheckLevel.Error,"bookings data check")\
    .hasSize(lambda x:x>0) \
    .isUnique('booking_id') \
    .isComplete('customer_id') \
    .isComplete('amount') \
    .isNonNegative('amount') \
    .isNonNegative('quantity') \
    .isNonNegative('discount')

# data quality checks on customers data 
customers_check=Check(spark,CheckLevel.Error,'customers data check') \
    .hasSize(lambda x:x>0) \
    .isUnique('customer_id') \
    .isComplete('customer_name') \
    .isComplete('customer_address') \
    .isComplete('phone_number') \
    .isComplete('email')

## now run the quality checks on the data 
## this will give the results but not in a dataframe format
bookings_dq_check=VerificationSuite(spark)\
    .onData(bookings_df)\
    .addCheck(bookings_check)\
    .run()

## now run the quality check on the customer data
customer_dq_check=VerificationSuite(spark)\
    .onData(customers_df)\
    .addCheck(customers_check)\
    .run()

## now convert the check results in dataframe format
bookings_dq_check_df=VerificationResult.checkResultsAsDataFrame(spark,bookings_dq_check)
display(bookings_dq_check_df)

customer_dq_check_df=VerificationResult.checkResultsAsDataFrame(spark,customer_dq_check)
display(customer_dq_check_df)

# ##check if the dataQuality check passed 
# if bookings_dq_check.status!='Success':
#     raise ValueError("data quality check failed for bookings data")

# if customer_dq_check.status!='Success':
#     raise ValueError("data quality check failed for customers data")

## add the ingestion time stamp to the bookings data 
bdf_incremental = bookings_df.withColumn(
    "ingestion_time", current_timestamp()
)

# Join with customers
df_joined = bdf_incremental.join(customers_df, "customer_id")

# Business transformation
df_transformed = df_joined \
    .withColumn("total_cost", col("amount") - col("discount")) \
    .filter(col("quantity") > 0)

# Aggregate
df_transformed_agg = df_transformed \
    .groupBy("booking_type", "customer_id") \
    .agg(
        sum("total_cost").alias("total_amount_sum"),
        sum("quantity").alias("total_quantity_sum")
    )

# Delta table logic
fact_table_path = "databricks1.default.bookings_fact"
fact_table_exists = spark._jsparkSession.catalog().tableExists(fact_table_path)

if fact_table_exists:
    df_existing = spark.read.format("delta").table(fact_table_path)
    df_combined = df_existing.unionByName(
        df_transformed_agg, allowMissingColumns=True
    )

    df_final_agg = df_combined \
        .groupBy("booking_type", "customer_id") \
        .agg(
            sum("total_amount_sum").alias("total_amount_sum"),
            sum("total_quantity_sum").alias("total_quantity_sum")
        )
else:
    df_final_agg = df_transformed_agg

display(df_final_agg)

df_final_agg.write\
    .format('delta')\
    .mode('overwrite')\
    .option('overwriteSchema','true')\
    .saveAsTable(fact_table_path)


scd_table_path='databricks1.default.customer_scd'
scd_table_exists=spark._jsparkSession.catalog().tableExists(scd_table_path)

## check if the scd table exists 
if scd_table_exists:
    ## if it does then load the scd table
    scd_table=DeltaTable.forName(spark,scd_table_path)
    display(scd_table.toDF())

    ## perform scd2 merge logic
    scd_table.alias('scd')\
        .merge(
            source=customers_df.alias("updates"),
            condition="scd.customer_id=updates.customer_id and scd.valid_to='9999-12-31'"
        )\
        .whenMatchedUpdate(
            set={
                'valid_to':'updates.valid_from'
            }
        )\
        .execute()
    
    customers_df.write.format('delta').mode('append').saveAsTable(scd_table_path)
else:
    customers_df.write.format('delta').mode('overwrite').saveAsTable(scd_table_path)

# COMMAND ----------


# %sql
# DROP TABLE databricks1.default.bookings_fact;
# DROP TABLE databricks1.default.customer_scd;

# COMMAND ----------

## read the customer SCD table and see all the data
# customer_scd_df=spark.read.format('delta').table('databricks1.default.customer_scd')
# display(customer_scd_df)