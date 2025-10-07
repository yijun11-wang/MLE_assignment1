import os
from pyspark.sql import functions as F

#the 4 datasets
RAW_FILES={
    "feature_clickstream":"feature_clickstream.csv",
    "features_attributes": "features_attributes.csv",
    "features_financials":"features_financials.csv",
    "lms_loan_daily":"lms_loan_daily.csv",
}

def _read_csv(spark,path:str):
    """read csv as dataframe"""
    return (spark.read.option("header",True)
    .option("inferSchema",True)
    .csv(path))

def run(spark,input_dir:str,output_dir:str):
    """bronze: from raw data to parquet, write in datamart/bronze/"""
    os.makedirs(output_dir,exist_ok=True)
    for table, filename in RAW_FILES.items():
        src=os.path.join(input_dir,filename)
        df=_read_csv(spark,src)
        #df_out =(df.withColumn("_ingested_at_utc",F.current_timestamp())
                   #.withColumn("_source_file",F.lit(filename)))
        #save to datamart/bronze/{table}
        dest=os.path.join(output_dir,table)
        (df.repartition(1)
               .write
               .mode("overwrite")
               .parquet(dest))
        #save as csv to easily open
        dest_csv = os.path.join(output_dir,f"{table}.csv")
        (df.toPandas()
           .to_csv(dest_csv,index=False))
        
        print(f"[bronze] write {table}->{dest} parquet and {dest_csv} csv")