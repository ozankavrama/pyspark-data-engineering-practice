from pyspark.sql import SparkSession
from spark_manager import BikeTripAnalyzer


def main():
    spark = SparkSession.builder.appName("BikeTripAnalyzer").enableHiveSupport().getOrCreate()
    
    analyzer=BikeTripAnalyzer(spark)

    print("Load started")
    raw_df=analyzer.load_data("data/*.zip")
    print(f"Row count: {raw_df.count()}")
    raw_df.printSchema()

    df=analyzer.reprocess_data(raw_df)
    df.printSchema()
    df.show(5)
    
    print("Analyze started")

    avg_duration=analyzer.avg_trip_duration_per_day(df)
    analyzer.save_report(avg_duration, "avg_trip_duration")
    print("Exercise-1 succeeded")

    daily_counts=analyzer.trips_per_day(df)
    analyzer.save_report(daily_counts, "daily_trip_counts")
    print("Exercise-2 succeeded")

    analyzer.save_report(analyzer.most_popular_station_per_month(df), "popular_stations_monthly")
    print("Exercise-3 succeeded")

    analyzer.save_report(analyzer.top_3_stations_last_two_weeks(df), "daily_top_3_stations")
    print("Exercise-4 succeeded")

    analyzer.save_report(analyzer.gender_trip_duration_analysis(df), "gender_duration")
    print("Exercise-5 succeeded")

    analyzer.save_report(analyzer.age_trip_analysis(df), "age_trip_stats")
    print("Exercise-6 succeeded")


if __name__ == "__main__":
    main()