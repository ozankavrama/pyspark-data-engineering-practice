import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import pytest
from pyspark.sql import SparkSession
from spark_manager import BikeTripAnalyzer
from pyspark.sql import Row

@pytest.fixture(scope="session")
def spark_session():
    return SparkSession.builder.master("local[*]").appName("BikeTests").getOrCreate()

@pytest.fixture
def analyzer(spark_session):
    return BikeTripAnalyzer(spark_session)

def test_gender_trip_duration_analysis(spark_session, analyzer):
    data = [
        Row(gender="Male", tripduration=100.0),
        Row(gender="Male", tripduration=200.0),
        Row(gender="Female", tripduration=500.0),
        Row(gender=None, tripduration=1000.0)
    ]
    df=spark_session.createDataFrame(data)
    result_df=analyzer.gender_trip_duration_analysis(df)
    results=result_df.collect()
    male_avg=[r['avg_duration'] for r in results if r['gender'] == "Male"][0]
    assert male_avg==150.0
    assert result_df.count() ==2

def test_age_trip_analysis(spark_session, analyzer):
    data= [
        Row(birthyear=1990, tripduration=100.0),
        Row(birthyear=1980, tripduration=500.0)
    ]
    df=spark_session.createDataFrame(data)
    result_df=analyzer.age_trip_analysis(df)
    results=result_df.collect()
    top_age=[r['age'] for r in results if r['category'] == 'Longest Trips'][0]
    assert top_age == 46