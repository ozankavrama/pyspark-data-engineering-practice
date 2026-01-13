from pyspark.sql import functions as F
from pyspark.sql.window import Window
import zipfile
import os

class HDDFailures:
    def __init__(self, spark_session):
        self.spark = spark_session

    def load_data(self, folder_name, file_name, file_ext, zip_ext_format):
        full_file_name = f"{file_name}{file_ext}"
        zip_full_name = f"{file_name}{file_ext}{zip_ext_format}"
        zip_full_path=os.path.join(folder_name, zip_full_name)
        try:
            print("Load started.")
            with zipfile.ZipFile(zip_full_path, 'r') as zip_ref:
                with zip_ref.open(full_file_name) as f:
                    data = f.read().decode('utf-8').splitlines()
            rdd = self.spark.sparkContext.parallelize(data)
            df = self.spark.read.csv(rdd, header=True, inferSchema=True)
            print("Load sucessfully completed.")
            print("SCHEMA \n")
            df.printSchema()
            print("SAMPLE DATA \n")
            df.select(df.columns[:5]).show(truncate=False)
            df.show(n=1, truncate=False, vertical=True)
            print(f"ROW COUNT: {df.count()}")
            print(f"COLUMN COUNT: {len(df.columns)}")
            return df
        except Exception as e:
            raise RuntimeError(f"Error at load \n\n spark_manager.HDDFailures.load_data \n\n MESSAGE: {e}")
        
    def add_file_name(self, df, file_name):
        try:
            print("Exercise 1 - Add File Name started.")
            result_df = df.withColumn("source_file", F.lit(file_name))
            print("Exercise 1 - Add File Name successfully completed.")
            result_df.printSchema()
            last_5_cols = result_df.columns[-5:]
            result_df.select(last_5_cols).show(truncate=False)
            print(f"ROW COUNT: {result_df.count()}")
            print(f"COLUMN COUNT: {len(result_df.columns)}")
            return result_df
        except Exception as e:
            raise RuntimeError(f"Error at Exercise - 1 \n\n spark_manager.HDDFailures.add_file_name \n\n MESSAGE: {e}")
    
    def add_file_date(self, df):
        try:
            print("Exercise 2 - Add File Date started.")
            result_df = df.withColumn("file_date", F.to_date(F.regexp_extract(F.col("source_file"), r'(\d{4}-\d{2}-\d{2})', 1), "yyyy-MM-dd"))
            print("Exercise 2 - Add File Date successfully completed.")
            result_df.select("source_file", "file_date").show(truncate=False)
            result_df.printSchema()
            return result_df
        except Exception as e:
            raise RuntimeError(f"Error at Exercise - 2 \n\n spark_manager.HDDFailures.add_file_date \n\n MESSAGE: {e}")   
            
    
    def add_brand(self, df):
        try:
            print("Exercise 3 - Add Brand started.")
            result_df = df.withColumn("brand", F.when(
                F.col("model").contains(" "),
                F.split(F.col("model"), " ").getItem(0),
            ).otherwise(F.lit("unknown")))
            print("Exercise 3 - Add Brand successfully completed.")
            result_df.select("model","brand").show(truncate=False)
            return result_df
        except Exception as e:
            raise RuntimeError(f"Error at Exercise - 3 \n\n spark_manager.HDDFailures.add_brand \n\n MESSAGE: {e}")
    
    def create_storage_ranking(self, df):
        try:
            print("Exercise 4 - Create Storage Ranking started.")
            df_temp = df.filter(F.col("capacity_bytes").isNotNull()).groupBy("model").agg(F.avg(F.col("capacity_bytes")).alias("avg_capacity_bytes")).select("model","avg_capacity_bytes")
            order_func = Window.orderBy(F.col("avg_capacity_bytes").desc())
            df_temp = df_temp.withColumn("storage_ranking", F.rank().over(order_func))
            df_temp.orderBy(F.col("storage_ranking").asc()).select("model","avg_capacity_bytes","storage_ranking").show(truncate=False) #.drop(F.col("avg_capacity_bytes"))
            result_df = df.join(df_temp, on="Model", how="left")
            print("Exercise 4 - Create Storage Ranking successfully completed.")
            result_df.select("model","capacity_bytes","avg_capacity_bytes","storage_ranking").show(truncate=False)
            result_df.printSchema()
            result_df.select(result_df.columns[-5:]).show(truncate=False)
            return result_df
        except Exception as e:
            raise RuntimeError(f"Error at Exercise - 4 \n\n spark_manager.HDDFailures.create_storage_ranking \n\n MESSAGE: {e}")
    
    def create_primary_key(self, df):
        try:
            print("Exercise 5 - Create Primary Key started.")
            pk_columns = ["date","serial_number"]
            total_count = df.count()
            distinct_count = df.select(pk_columns).distinct().count()
            is_unique = total_count == distinct_count
            if is_unique:
                df_with_pk = df.withColumn("primary_key", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in pk_columns]), 256))
                df_with_pk.select("primary_key", *pk_columns).show(truncate=False)
                print("Exercise 5 - Create Primary Key successfully completed.")
                return df_with_pk
            else:
                print(f"{pk_columns} can't provide unique indeks for the dataset.")

        except Exception as e:
            raise RuntimeError(f"Error at Exercise - 5 \n\n spark_manager.HDDFailures.create_primary_key \n\n MESSAGE: {e}")