INPUT_PATH = "s3://myweatherbucket-1/data/Weather_Report_open-meteo-54.36N18.62E25m.csv"
OUTPUT_WEEKLY_CSV = "s3://myweatherbucket-1/output/weekly_trends"
OUTPUT_MONTHLY_CSV = "s3://myweatherbucket-1/output/monthly_trends"
OUTPUT_PLOTS = "s3://myweatherbucket-1/output/plot_trends"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, weekofyear, month, min as spark_min, max as spark_max, avg, sum as spark_sum
from pyspark.sql.types import DoubleType, TimestampType
import matplotlib.pyplot as plt
import os
import csv
import boto3
from urllib.parse import urlparse


def main():
    spark = SparkSession.builder \
        .appName("WeatherTrendsAnalysis") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("spark.hadoop.fs.s3a.connection.timeout", "60000") \
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000") \
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60000") \
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400000") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.InstanceProfileCredentialsProvider") \
        .getOrCreate()

    try:
        df = spark.read.csv(INPUT_PATH, header=True)
        
        cleaned_df = df.select(
            col("time").cast(TimestampType()).alias("timestamp"),
            col("temperature_2m_max").cast(DoubleType()).alias("temp_max"),
            col("temperature_2m_min").cast(DoubleType()).alias("temp_min"),
            col("temperature_2m_mean").cast(DoubleType()).alias("temp_mean"),
            col("wind_speed_10m_mean").cast(DoubleType()).alias("wind_speed"),
            col("precipitation_sum").cast(DoubleType()).alias("precip")
        ).na.drop()
        
        processed_df = cleaned_df.withColumn("date", to_date("timestamp")) \
                                 .withColumn("week", weekofyear("timestamp")) \
                                 .withColumn("month", month("timestamp"))

        weekly_trends, monthly_trends = calculate_trends(processed_df)
        
        summarize_trends(weekly_trends, monthly_trends)
        save_results(weekly_trends, monthly_trends, OUTPUT_WEEKLY_CSV, OUTPUT_MONTHLY_CSV)

    except Exception as e:
        if "Path does not exist" in str(e):
            print(f"Error: Input data not found at '{INPUT_PATH}'.")
        else:
            print(f"An error occurred during Spark processing: {e}")
    finally:
        spark.stop()


def calculate_trends(df):
    weekly = df.groupBy("week").agg(spark_min("temp_min").alias("min_temp"), spark_max("temp_max").alias("max_temp"), avg("temp_mean").alias("avg_temp"), avg("wind_speed").alias("avg_wind"), spark_sum("precip").alias("total_precip")).orderBy("week")
    monthly = df.groupBy("month").agg(spark_min("temp_min").alias("min_temp"), spark_max("temp_max").alias("max_temp"), avg("temp_mean").alias("avg_temp"), avg("wind_speed").alias("avg_wind"), spark_sum("precip").alias("total_precip")).orderBy("month")
    return weekly, monthly

def summarize_trends(weekly, monthly):
    print("\n### Weekly Weather Summary ###"); 
    weekly.show(truncate=False);
    print("\n### Monthly Weather Summary ###"); 
    monthly.show(truncate=False);

def save_results(weekly_trends, monthly_trends, path_weekly, path_monthly):
    weekly_trends.write.mode("overwrite").csv(path_weekly, header=True)
    monthly_trends.write.mode("overwrite").csv(path_monthly, header=True)
    print("\nResults saved to output folder")

def read_spark_csv_from_s3(s3_path, sort_key_column):
    try:
        parsed_url = urlparse(s3_path)
        bucket_name = parsed_url.netloc
        prefix = parsed_url.path.lstrip('/')
        
        s3_client = boto3.client('s3')
        response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
        
        csv_files = [obj['Key'] for obj in response.get('Contents', []) if obj['Key'].endswith('.csv')]
        if not csv_files:
            print(f"No CSV file found at S3 path: {s3_path}")
            return None
        
        csv_key = csv_files[0]
        csv_object = s3_client.get_object(Bucket=bucket_name, Key=csv_key)
        csv_content = csv_object['Body'].read().decode('utf-8')
        
        reader = csv.reader(csv_content.splitlines())
        header = next(reader)
        all_rows = list(reader)

        col_index = header.index(sort_key_column)
        typed_rows = [[int(item) if i == col_index else float(item) for i, item in enumerate(row)] for row in all_rows]
        sorted_rows = sorted(typed_rows, key=lambda x: x[col_index])
        sorted_columns = list(zip(*sorted_rows))
        data_dict = {col_name: list(sorted_columns[i]) for i, col_name in enumerate(header)}
        
        return data_dict

    except Exception as e:
        print(f"Error reading from S3 path {s3_path}: {e}")
        return None

def calculate_linear_regression(x_vals, y_vals):
    n = len(x_vals);
    if n == 0: return 0, 0
    x_mean = sum(x_vals) / n; y_mean = sum(y_vals) / n
    numerator = sum((x_vals[i] - x_mean) * (y_vals[i] - y_mean) for i in range(n))
    denominator = sum((x_vals[i] - x_mean) ** 2 for i in range(n))
    if denominator == 0: return 0, y_mean
    m = numerator / denominator; b = y_mean - m * x_mean
    return m, b

def plot_and_predict_trends():
    print("\n--- Starting Plot Generation & Prediction ---")
    
    weekly_data = read_spark_csv_from_s3(OUTPUT_WEEKLY_CSV, 'week')
    monthly_data = read_spark_csv_from_s3(OUTPUT_MONTHLY_CSV, 'month')

    if weekly_data is None or monthly_data is None:
        print("\nError: Could not find or read CSV files from S3. Cannot run plotting or prediction.")
        if weekly_data is None: print(f"Weekly data not found in '{OUTPUT_WEEKLY_CSV}'")
        if monthly_data is None: print(f"Monthly data not found in '{OUTPUT_MONTHLY_CSV}'")
        return

    x_train = weekly_data['week']; last_week = x_train[-1]; future_weeks = list(range(last_week + 1, last_week + 5))
    slope_temp, intercept_temp = calculate_linear_regression(x_train, weekly_data['avg_temp']); predicted_temps = [(slope_temp * w + intercept_temp) for w in future_weeks]
    slope_wind, intercept_wind = calculate_linear_regression(x_train, weekly_data['avg_wind']); predicted_wind = [(slope_wind * w + intercept_wind) for w in future_weeks]
    slope_precip, intercept_precip = calculate_linear_regression(x_train, weekly_data['total_precip']); predicted_precip = [max(0, (slope_precip * w + intercept_precip)) for w in future_weeks]
    print("\n### 4-Week Weather Forecast ###"); 
    print(f"{'Week':<6} | {'Avg Temp (°C)':<15} | {'Avg Wind (km/h)':<18} | {'Total Precip (mm)':<20}"); 
    print("-" * 65)
    for i, week in enumerate(future_weeks): print(f"{week:<6} | {predicted_temps[i]:<15.2f} | {predicted_wind[i]:<18.2f} | {predicted_precip[i]:<20.2f}")
    print("-----------------------------------------")

    s3_client = boto3.client('s3')
    parsed_url = urlparse(OUTPUT_PLOTS)
    bucket_name = parsed_url.netloc

    plt.figure(figsize=(14, 12)); plt.suptitle('Weekly Weather Trends & Forecasts', fontsize=16)
    ax1 = plt.subplot(3, 1, 1); ax1.plot(x_train, weekly_data['avg_temp'], marker='o', linestyle='-', label='Historical Avg Temp', zorder=2); trend_line_temp = [(slope_temp * x + intercept_temp) for x in x_train]; ax1.plot(x_train, trend_line_temp, color='black', linestyle='--', label='Learned Trend', zorder=1); ax1.plot(future_weeks, predicted_temps, marker='o', linestyle='-', color='red', label='Forecasted Avg Temp', zorder=3); ax1.set_title('Temperature Analysis & Forecast'); ax1.set_ylabel('Temperature (°C)'); ax1.legend(); ax1.grid(True)
    ax2 = plt.subplot(3, 1, 2); ax2.plot(x_train, weekly_data['avg_wind'], marker='o', linestyle='-', color='green', label='Historical Avg Wind', zorder=2); trend_line_wind = [(slope_wind * x + intercept_wind) for x in x_train]; ax2.plot(x_train, trend_line_wind, color='black', linestyle='--', label='Learned Trend', zorder=1); ax2.plot(future_weeks, predicted_wind, marker='o', linestyle='-', color='red', label='Forecasted Avg Wind', zorder=3); ax2.set_title('Wind Speed Analysis & Forecast'); ax2.set_ylabel('Wind Speed (km/h)'); ax2.legend(); ax2.grid(True)
    ax3 = plt.subplot(3, 1, 3); ax3.bar(x_train, weekly_data['total_precip'], color='purple', label='Historical Total Precip'); trend_line_precip = [max(0, (slope_precip * x + intercept_precip)) for x in x_train]; ax3.plot(x_train, trend_line_precip, color='black', linestyle='--', label='Learned Trend', zorder=2); ax3.plot(future_weeks, predicted_precip, marker='o', linestyle='-', color='red', label='Forecasted Total Precip', zorder=3); ax3.set_title('Precipitation Analysis & Forecast'); ax3.set_xlabel('Week of the Year'); ax3.set_ylabel('Precipitation (mm)'); ax3.legend(); ax3.grid(axis='y')
    plt.tight_layout(rect=[0, 0.03, 1, 0.95])
    
    local_weekly_path = 'weekly_trends_temp.png'
    plt.savefig(local_weekly_path)
    s3_weekly_key = os.path.join(parsed_url.path.lstrip('/'), 'weekly_trends_and_forecasts_plot.png')
    s3_client.upload_file(local_weekly_path, bucket_name, s3_weekly_key)
    print(f"\nSaved weekly trends and forecasts plot to: 's3://{bucket_name}/{s3_weekly_key}'")

    plt.figure(figsize=(14, 12)); plt.suptitle('Monthly Weather Trends', fontsize=16)
    plt.subplot(3, 1, 1); plt.plot(monthly_data['month'], monthly_data['min_temp'], marker='o', linestyle='-', label='Min Temp'); plt.plot(monthly_data['month'], monthly_data['max_temp'], marker='o', linestyle='-', label='Max Temp'); plt.plot(monthly_data['month'], monthly_data['avg_temp'], marker='o', linestyle='--', label='Avg Temp'); plt.title('Monthly Temperature Analysis'); plt.xlabel('Month'); plt.ylabel('Temperature (°C)'); plt.xticks(range(1, 13)); plt.legend(); plt.grid(True)
    plt.subplot(3, 1, 2); plt.plot(monthly_data['month'], monthly_data['avg_wind'], marker='o', linestyle='-', color='green'); plt.title('Monthly Average Wind Speed'); plt.xlabel('Month'); plt.ylabel('Wind Speed (km/h)'); plt.xticks(range(1, 13)); plt.grid(True)
    plt.subplot(3, 1, 3); plt.bar(monthly_data['month'], monthly_data['total_precip'], color='purple'); plt.title('Monthly Total Precipitation'); plt.xlabel('Month'); plt.ylabel('Precipitation (mm)'); plt.xticks(range(1, 13)); plt.grid(axis='y'); plt.tight_layout(rect=[0, 0.03, 1, 0.95])

    local_monthly_path = 'monthly_trends_temp.png'
    plt.savefig(local_monthly_path)
    s3_monthly_key = os.path.join(parsed_url.path.lstrip('/'), 'monthly_trends_plot.png')
    s3_client.upload_file(local_monthly_path, bucket_name, s3_monthly_key)
    print(f"Saved monthly trends plot to: 's3://{bucket_name}/{s3_monthly_key}'")

    os.remove(local_weekly_path)
    os.remove(local_monthly_path)


if __name__ == "__main__":
    main()
    plot_and_predict_trends()