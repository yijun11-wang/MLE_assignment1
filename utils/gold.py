import os
from pyspark.sql import functions as F
from pyspark.sql.types import StringType,IntegerType,FloatType, DateType
from datetime import datetime, timedelta


def load_filtered_table(spark, silver_dir,table_name,snapshot_date_str):
    df = spark.read.parquet(os.path.join(silver_dir,f"{table_name}.parquet"))
    df = df.filter(F.col("snapshot_date")==F.to_date(F.lit(snapshot_date_str),"yyyy-MM-dd"))
    return df


def build_feature_store(spark, silver_dir, gold_dir,snapshot_date_str):
    """join 3 silver tables into one feature store"""
    feature_dir = os.path.join(gold_dir,"feature_store")
    os.makedirs(feature_dir,exist_ok=True)


    click = load_filtered_table(spark,silver_dir, "feature_clickstream",snapshot_date_str)
    attr  = load_filtered_table(spark,silver_dir, "features_attributes",snapshot_date_str)
    fin   = load_filtered_table(spark,silver_dir, "features_financials",snapshot_date_str)
    loan  = load_filtered_table(spark,silver_dir, "lms_loan_daily",snapshot_date_str)


    # select columns to save
    click = click.select("customer_id", "snapshot_date", "total_clicks", "avg_clicks")
    attr  = attr.select("customer_id", "snapshot_date", "age", "occupation")
    fin   = fin.select("customer_id", "snapshot_date",
                       "annual_income", "monthly_inhand_salary",
                       "num_bank_accounts", "num_credit_card", "interest_rate",
                       "num_of_loan", "is_bad_credit", "credit_history_total_months")
    loan_app = loan.filter(F.col("mob")==0).select("loan_id","customer_id","snapshot_date",
                        "loan_start_date", "loan_amt","tenure","installment_num")


    feature_store = loan_app \
        .join(attr, ["customer_id", "snapshot_date"], "left") \
        .join(fin, ["customer_id", "snapshot_date"], "left") \
        .join(click, ["customer_id", "snapshot_date"], "left")
       


    filepath = os.path.join(feature_dir, f"feature_store_{snapshot_date_str}.parquet")
    feature_store.write.mode("overwrite").parquet(filepath)
   
    #save to csv
    #csvpath=os.path.join(gold_dir, f"gold_feature_store_{snapshot_date_str}.csv")
    #feature_store.toPandas().to_csv(csvpath,index=False)


    print(f"[Gold] feature store saved: {filepath}")
    return feature_store




def build_label_store(spark, silver_dir, gold_dir, snapshot_date_str, dpd_threshold=30, mob=6):
    """derive label store from lms_loan_daily"""
    label_dir = os.path.join(gold_dir,"label_store")
    os.makedirs(label_dir, exist_ok=True)


    loan = spark.read.parquet(os.path.join(silver_dir, "lms_loan_daily.parquet"))


    loan_mob = loan.filter(F.col("mob")==mob)


    label_store = loan_mob.withColumn(
        "label",F.when(F.col("dpd")>=dpd_threshold,1).otherwise(0).cast(IntegerType())
    ).withColumn(
        "label_def",F.lit(f"{dpd_threshold}dpd_{mob}mob").cast(StringType())
    ).select("loan_id","customer_id","snapshot_date","label","label_def")
   


    filepath = os.path.join(label_dir, f"label_store_{snapshot_date_str}.parquet")
    label_store.write.mode("overwrite").parquet(filepath)


    #csvpath=os.path.join(gold_dir, f"gold_label_store_{snapshot_date_str}.csv")
    #label_store.toPandas().to_csv(csvpath,index=False)


    print(f"[Gold] label store saved: {filepath}")
    return label_store


def run(spark,silver_dir:str, gold_dir:str, snapshot_date_str:str, dpd_threshold=30, mob=6):
    feature_store = build_feature_store(spark, silver_dir, gold_dir, snapshot_date_str)
    label_store = build_label_store(spark, silver_dir, gold_dir,snapshot_date_str, dpd_threshold,mob)
    return feature_store, label_store
