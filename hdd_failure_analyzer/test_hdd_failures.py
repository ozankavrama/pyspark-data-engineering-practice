import pytest
from spark_manager import HDDFailures
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark_session():
    return SparkSession.builder.master("local[1]").appName("Test_HDDFailures").getOrCreate()

@pytest.fixture
def analyzer(spark_session):
    return HDDFailures(spark_session)

@pytest.fixture
def test_df(spark_session, analyzer):
    test_df = analyzer.load_data('data', 'test_hard-drive-2022-01-01-failures','.csv','.zip')
    return test_df

def test_load_data_columns(test_df):
    expected_columns = ["date", "serial_number", "model", "capacity_bytes"]
    assert all(col in test_df.columns for col in expected_columns)
    assert test_df.count() >= 3

def test_add_file_name(analyzer, test_df):
    file_name='test_hard-drive-2022-01-01-failures'
    result = analyzer.add_file_name(test_df, file_name)
    assert "source_file" in result.columns
    assert result.select("source_file").first()[0] == file_name

def test_add_file_date(analyzer, test_df):
    file_name='test_hard-drive-2022-01-01-failures'
    df = analyzer.add_file_name(test_df, file_name)
    result = analyzer.add_file_date(df)
    date_val=result.select("file_date").first()[0]
    assert str(date_val)=="2022-01-01"

def test_add_brand_logic(analyzer, test_df):
    result = analyzer.add_brand(test_df)
    unique_brands = [row.brand for row in result.select("brand").distinct().collect()]
    assert "unknown" in unique_brands

def test_create_storage_ranking(analyzer, test_df):
    result = analyzer.create_storage_ranking(test_df)
    top_rank = result.filter("storage_ranking = 1").select("model").first()[0]
    assert top_rank == "ST14000NM001G"

def test_create_primary_key(analyzer, test_df):
    result = analyzer.create_primary_key(test_df)
    assert "primary_key" in result.columns
