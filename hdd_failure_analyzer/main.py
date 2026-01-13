from pyspark.sql import SparkSession
from spark_manager import HDDFailures


def main():
    spark = SparkSession.builder.appName("HDDFailures").getOrCreate()
    analyzer=HDDFailures(spark)

    folder_name = "data"
    file_name = "hard-drive-2022-01-01-failures"
    file_ext = ".csv"
    zip_ext_format = ".zip"
    raw_df = analyzer.load_data(folder_name, file_name, file_ext, zip_ext_format)

    df = analyzer.add_file_name(raw_df, file_name)
    df = analyzer.add_file_date(df)
    df = analyzer.add_brand(df)
    df = analyzer.create_storage_ranking(df)
    df = analyzer.create_primary_key(df)

    df.printSchema()
    df.show(n=1, truncate=False, vertical=True)
    print("Exit")
    spark.stop()

if __name__ == "__main__":
    main()