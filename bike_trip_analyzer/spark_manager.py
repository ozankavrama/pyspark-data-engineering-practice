from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType, IntegerType, DoubleType
import zipfile
import os
import glob

class BikeTripAnalyzer:
    def __init__(self, spark_session):
        self.spark = spark_session

    def standardize_df(self, df):
        cols = df.columns
        if 'trip_id' in cols:
            result_df = df.select(
                F.col("trip_id").cast(StringType()),
                F.to_timestamp("start_time","yyyy-MM-dd HH:mm:ss").alias("start_time"),
                F.col("tripduration").cast(DoubleType()),
                F.col("from_station_name").alias("station_name"),
                F.col("gender"),
                F.col("birthyear").cast(IntegerType())
            )
        elif 'ride_id' in cols:
            result_df = df.select(
                F.col("ride_id").alias("trip_id"),
                F.col("started_at").alias("start_time"),
                (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")).cast(DoubleType()).alias("tripduration"),
                F.col("start_station_name").alias("station_name"),
                F.lit(None).cast(StringType()).alias("gender"),
                F.lit(None).cast(IntegerType()).alias("birthyear")
            )
        result_df.show(5)
        return result_df

    def load_data(self, path_pattern):
        zip_files=glob.glob(path_pattern)
        all_dfs=[]
        for zip_file in zip_files:
            with zipfile.ZipFile(zip_file, 'r') as z:
                csv_filename=[f for f in z.namelist() if f.endswith('.csv')][0]
                with z.open(csv_filename) as f:
                    data = f.read().decode('utf-8').splitlines()                   
        rdd = self.spark.sparkContext.parallelize(data)
        df = self.spark.read.csv(rdd, header=True, inferSchema=True)
        final_df = self.standardize_df(df)
        return final_df
    
    def reprocess_data(self, df):
        return df.withColumn("date", F.to_date("start_time")) \
                .withColumn("month", F.month("start_time"))

    def avg_trip_duration_per_day(self, df):
        return df.groupBy("date").agg(F.avg("tripduration").alias("avg_duration"))
    
    def trips_per_day(self, df):
        return df.groupBy("date").count().withColumnRenamed("count", "totaltrips")
    
    def most_popular_station_per_month(self, df):
        station_counts = df.groupBy("month", "station_name").count()
        window_func = Window.partitionBy("month").orderBy(F.col("count").desc())
        return station_counts.withColumn("rank", F.rank().over(window_func)).filter(F.col("rank")==1).drop("rank")
    
    def top_3_stations_last_two_weeks(self, df):
        max_date=df.select(F.max("date")).collect()[0][0]
        two_weeks_ago=F.date_sub(F.lit(max_date), 14)
        filtered_df = df.filter(F.col("date") >= two_weeks_ago)
        daily_counts=filtered_df.groupBy("date", "station_name").count()
        window_func=Window.partitionBy("date").orderBy(F.col("count").desc())
        return daily_counts.withColumn("rank", F.row_number().over(window_func)).filter(F.col("rank")<=3)
    
    def gender_trip_duration_analysis(self, df):
        return df.filter(F.col("gender").isNotNull()).groupBy("gender").agg(F.avg("tripduration").alias("avg_duration")).orderBy(F.col("avg_duration").desc())
    
    def age_trip_analysis(self, df):
        age_df=df.filter(F.col("birthyear").isNotNull() & F.col("tripduration").isNotNull()).withColumn("age",F.lit(2026)-F.col("birthyear"))
        age_stats=age_df.groupBy("age").agg(F.avg("tripduration").alias("avg_duration"))
        longest_ages=age_stats.orderBy(F.col("avg_duration").desc()).limit(10).withColumn("category", F.lit("Longest Trips"))
        shortest_ages=age_stats.orderBy(F.col("avg_duration").asc()).limit(10).withColumn("category", F.lit("Shortest Trips"))
        return longest_ages.union(shortest_ages)
    
    def save_report(self, df, report_name):
        if not os.path.exists("reports"):
            os.makedirs("reports")
        pandas_df=df.toPandas()
        output_path = f"reports/{report_name}.csv"
        pandas_df.to_csv(output_path, index=False)