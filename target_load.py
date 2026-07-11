# Databricks notebook source
from delta.tables import *

stage_table_name='databricks1.default.staging_zn_new'
target_tabel_name='databricks1.default.target_zn_new'

## read the data from the stage table 
stage_df = spark.read.table(stage_table_name)

## create an equivalent target table schema if target doesn't exists 
if not spark._jsparkSession.catalog().tableExists(target_tabel_name):
    stage_df.write.saveAsTable(target_tabel_name)
else:
    ## perform delta table merge query for upsert based on tracking_num column 
    target_table = DeltaTable.forName(spark,target_tabel_name)

    ## define the merge condition 
    merge_condition = "stage.tracking_num = target.tracking_num"

    ## execute the merge operation 
    target_table.alias('target').merge(
        stage_df.alias('stage'),merge_condition
    ).whenMatchedDelete().execute()

    stage_df.write.format('delta').mode('append').saveAsTable(target_tabel_name)    