import os
from pyspark.sql import functions as F
from pyspark.sql.types import StringType,IntegerType,FloatType, DateType

BRONZE_TABLES=[
    "feature_clickstream",
    "features_attributes",
    "features_financials",
    "lms_loan_daily",
]
#clean data: enforce schema/data type
def clean_column_names(df):
    """change to lowercase"""
    for col in df.columns:
        df=df.withColumnRenamed(col,col.strip().lower())
    return df 
def enforce_schema(df,table_name:str):
    """enforce schema for each table"""
    if table_name=="feature_clickstream":
        column_type_map={
            **{f"fe_{i}":FloatType() for i in range(1,21)},
            "customer_id":StringType(),
            "snapshot_date":DateType(),
        }
    elif table_name =="features_attributes":
        column_type_map={
            "customer_id":StringType(),
            "name":StringType(),
            "age":IntegerType(),
            "ssn":StringType(),
            "occupation":StringType(),
            "snapshot_date":DateType(),
        }
    elif table_name=="features_financials":
        column_type_map = {
                "customer_id": StringType(),
                "annual_income": FloatType(),
                "monthly_inhand_salary": FloatType(),
                "num_bank_accounts": IntegerType(),
                "num_credit_card": IntegerType(),
                "interest_rate": FloatType(),
                "num_of_loan": IntegerType(),
                "type_of_loan": StringType(),
                "delay_from_due_date": IntegerType(),
                "num_of_delayed_payment": IntegerType(),
                "changed_credit_limit": FloatType(),
                "num_credit_inquiries": IntegerType(),
                "credit_mix": StringType(),
                "outstanding_debt": FloatType(),
                "credit_utilization_ratio": FloatType(),
                "credit_history_age": StringType(),   
                "payment_of_min_amount": StringType(),
                "total_emi_per_month": FloatType(),
                "amount_invested_monthly": FloatType(),
                "payment_behaviour": StringType(),
                "monthly_balance": FloatType(),
                "snapshot_date": DateType(),
            }

    elif table_name == "lms_loan_daily":
        column_type_map = {
            "loan_id": StringType(),
            "customer_id": StringType(),
            "loan_start_date": DateType(),
            "tenure": IntegerType(),
            "installment_num": IntegerType(),
            "loan_amt": FloatType(),
            "due_amt": FloatType(),
            "paid_amt": FloatType(),
            "overdue_amt": FloatType(),
            "balance": FloatType(),
            "snapshot_date": DateType(),
        }
    else:
        column_type_map={}
    
    for column, new_type in column_type_map.items():
        df = df.withColumn(column, df[column].cast(new_type))
    return df 

def clean_data(df, table_name: str):
    """basic cleaned rule"""
    # remove duplicated
    df = df.dropDuplicates()

    # remove missing customer_id
    if "customer_id" in df.columns:
        df = df.filter(df["customer_id"].isNotNull())

    # remove negative value in integer/float column
    for col_name, dtype in df.dtypes:
        if dtype in ("int", "double", "float"):
            df = df.filter((F.col(col_name) >= 0) | (F.col(col_name).isNull()))

    return df


#filter data
def filter_check(df,table_name:str):
    if table_name =="features_attributes":
        df=df.filter((F.col("age")>=0) & (F.col("age")<=100)) #remove extreme value of age
        df=df.filter(F.col("ssn").rlike(r"^\d{3}-\d{2}-\d{4}$"))

        df=df.withColumn(
            "occupation", F.when(F.col("occupation")=="_______",F.lit("Unknown"))
            .otherwise(F.col("occupation"))
        )
    return df

# augment data
def augment_data(df, table_name: str):
    """augmented data"""
    if table_name == "feature_clickstream":
        # count total click and average click
        fe_cols = [f"fe_{i}" for i in range(1, 21) if f"fe_{i}" in df.columns]
        
        df = df.withColumn("total_clicks", sum([F.col(c) for c in fe_cols]))
        df = df.withColumn("avg_clicks", F.col("total_clicks") / len(fe_cols))


    elif table_name == "features_financials":
        # change "10 Years and 9 Months" to year and month
        
        df = (
            df.withColumn(
                "credit_history_years",
                F.regexp_extract("credit_history_age", r"(\d+)\s+Years", 1).cast(IntegerType())
            )
            .withColumn(
                "credit_history_months_only",
                F.regexp_extract("credit_history_age", r"(\d+)\s+Months", 1).cast(IntegerType())
            )
            .fillna(0, ["credit_history_years", "credit_history_months_only"])
            .withColumn(
                "credit_history_total_months",
                F.col("credit_history_years") * 12 + F.col("credit_history_months_only")
            )
        )

        # whether it is bad credit
        df = df.withColumn("is_bad_credit", F.when(F.col("credit_mix") == "Bad", 1).otherwise(0))

    elif table_name == "lms_loan_daily":
        #add month on book
        df = df.withColumn("mob",F.col("installment_num").cast(IntegerType()))
        # installment_missed
        df = df.withColumn(
            "installments_missed",
            F.ceil(F.col("overdue_amt") / F.when(F.col("due_amt") != 0, F.col("due_amt")).otherwise(1))
        )

        # payment_ratio
        df = df.withColumn(
            "payment_ratio",
            F.when(F.col("due_amt") > 0, F.col("paid_amt") / F.col("due_amt")).otherwise(0.0)
        )

        # first_missed_date
        df = df.withColumn(
            "first_missed_date",
            F.when(F.col("installments_missed") > 0,
                   F.add_months(F.col("snapshot_date"), -1 * F.col("installments_missed"))
            ).cast(DateType())
        )

        # dpd = snapshot_date - first_missed_date
        df = df.withColumn(
            "dpd",
            F.when(F.col("overdue_amt") > 0.0,
                   F.datediff(F.col("snapshot_date"), F.col("first_missed_date"))
            ).otherwise(0).cast(IntegerType())
        )


    return df



def run(spark,  bronze_dir:str, silver_dir:str):
    """clean bronze, save to silver"""
    os.makedirs(silver_dir,exist_ok=True)

    for table in BRONZE_TABLES:
        src = os.path.join(bronze_dir,table)
        dest = os.path.join(silver_dir,table)
        #read bronze parquet file
        df=spark.read.parquet(src)

        #apply the function defined above
        df=clean_column_names(df)
        df=enforce_schema(df,table)
        df=filter_check(df,table)
        df=clean_data(df,table)
        df=augment_data(df,table)

        filepath = os.path.join(silver_dir,f"{table}.parquet")
        df.write.mode("overwrite").parquet(filepath)
        #save as csv
        csvpath=os.path.join(silver_dir,f"{table}.csv")
        df.toPandas().to_csv(csvpath,index=False)
        
        print(f"[Silver] wrote {table}->{dest} parquet and csv")

        