# Databricks notebook source
source_dir = 'dbfs:/FileStore/staging_zn/'
target_dir = 'dbfs:/FileStore/archive/'
delta_table='databricks1.default.staging_zn_new'

## read the csv file in the dbfs file path under staging_zn
df = spark.read.csv(source_dir, header=True, inferSchema=True)

## create a delta table if it does not exists else overwrite the data within existing one 
df.write.format('delta').mode('overwrite').saveAsTable(delta_table)

# list all the files in the source dir
files = dbutils.fs.ls(source_dir)

for file in files :
    src_path=file.path
    ## construct the path for moving 
    target_path=target_dir+src_path.split("/")[-1]
    ## move the file 
    dbutils.fs.mv(src_path,target_path)
