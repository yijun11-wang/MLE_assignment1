from pyspark.sql import SparkSession
from utils import bronze,silver,gold
from datetime import datetime 
import os 

#initialize sparksession
def get_spark():
    """
    create spark
    """
    return (
        SparkSession.builder
        .appName("loan-default-etl")
        .master("local[*]")
        .config("spark.sql.session.timeZone","UTC")
        .getOrCreate()
    )


# generate list of dates to process
def generate_first_of_month_dates(start_date_str, end_date_str):
    # Convert the date strings to datetime objects
    start_date = datetime.strptime(start_date_str, "%Y-%m-%d")
    end_date = datetime.strptime(end_date_str, "%Y-%m-%d")
   
    # List to store the first of month dates
    first_of_month_dates = []

    # Start from the first of the month of the start_date
    current_date = datetime(start_date.year, start_date.month, 1)

    while current_date <= end_date:
        # Append the date in yyyy-mm-dd format
        first_of_month_dates.append(current_date.strftime("%Y-%m-%d"))
       
        # Move to the first of the next month
        if current_date.month == 12:
            current_date = datetime(current_date.year + 1, 1, 1)
        else:
            current_date = datetime(current_date.year, current_date.month + 1, 1)


    return first_of_month_dates

#create bronze datalake
def main():
    snapshot_date_str="2023-01-01"
    spark = get_spark()
    input_dir="data"
    bronze_dir="datamart/bronze"
    silver_dir="datamart/silver"
    gold_dir="datamart/gold"

    #set log level to ERROR to hide warnings
    spark.sparkContext.setLogLevel("ERROR")
    #bronze.run(spark,input_dir,bronze_dir)
    #silver.run(spark,bronze_dir,silver_dir)
    start_date_str = "2023-01-01"
    end_date_str = "2024-12-01"
    dates_str_lst = generate_first_of_month_dates(start_date_str, end_date_str)
    for snapshot_date_str in dates_str_lst:
        gold.run(spark,silver_dir,gold_dir,snapshot_date_str, dpd_threshold=30, mob=6)
    spark.stop()

if __name__=="__main__":
    main()

