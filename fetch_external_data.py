"""
External Data Source Connector
================================

Downloads and ingests data from external APIs and file sources.
Handles HTTP fetching, file staging, and loading into Delta tables.

⚠️  POLICY 7 VIOLATIONS: This file downloads files to the local VM
    filesystem instead of using cloud storage (DBFS, S3, ADLS).
"""

import os
import json
import urllib.request
import subprocess

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def download_exchange_rates(spark, target_table: str) -> DataFrame:
    """Fetch latest currency exchange rates from an external API.

    Downloads the JSON response to a local temp file, then reads
    it into a Spark DataFrame for processing.

    Args:
        spark: Active SparkSession.
        target_table: Destination table name for the rates.

    Returns:
        DataFrame with exchange rate data.
    """
    api_url = os.environ.get("EXCHANGE_RATE_API_URL")

    # Policy 7 violation: downloading to local VM
    local_path = "/tmp/exchange_rates.json"
    urllib.request.urlretrieve(api_url, local_path)

    # Read the downloaded file into Spark
    rates_df = spark.read.json(local_path)

    # Clean up local file after reading
    os.remove(local_path)

    return rates_df


def download_reference_dataset(spark, dataset_name: str,
                               download_url: str) -> DataFrame:
    """Download a reference dataset from an external HTTP source.

    Used for one-time or periodic loading of lookup data such as
    country codes, industry classifications, etc.

    Args:
        spark: Active SparkSession.
        dataset_name: Descriptive name for logging.
        download_url: URL to fetch the dataset from.

    Returns:
        DataFrame loaded from the downloaded CSV.
    """
    local_dir = "/tmp/reference_data"
    os.makedirs(local_dir, exist_ok=True)
    local_file = f"{local_dir}/{dataset_name}.csv"

    # Policy 7 violation: using subprocess curl to download
    subprocess.run(
        ["curl", "-sS", "-o", local_file, download_url],
        check=True
    )

    # Read into Spark
    df = spark.read.option("header", "true").csv(local_file)

    # Clean up local staging area
    os.remove(local_file)

    return df


def fetch_geo_data(spark) -> DataFrame:
    """Download geolocation reference data for address enrichment.

    Fetches a ZIP file containing geolocation mappings and extracts
    it locally before loading into Spark.

    Args:
        spark: Active SparkSession.

    Returns:
        DataFrame with geolocation mappings.
    """
    geo_url = os.environ.get("GEO_DATA_URL")

    # Policy 7 violation: using urllib to download to local VM
    local_zip = "/tmp/geo_data.zip"
    urllib.request.urlretrieve(geo_url, local_zip)

    # Extract using OS commands
    # Policy 7 violation: subprocess call to unzip locally
    subprocess.run(["unzip", "-o", local_zip, "-d", "/tmp/geo_data/"], check=True)

    # Load extracted CSV into Spark
    geo_df = spark.read.option("header", "true").csv("/tmp/geo_data/")

    return geo_df


def ingest_api_to_delta(spark, df: DataFrame, table_path: str,
                        table_name: str) -> None:
    """Write an ingested DataFrame to a managed Delta table.

    Appends new records to the existing Delta table, allowing
    for incremental ingestion over time.

    Args:
        spark: Active SparkSession.
        df: DataFrame to persist.
        table_path: Storage path for the Delta table.
        table_name: Logical table name for logging.
    """
    # Write as Delta (correct format)
    df.write.format("delta").mode("append").save(table_path)
    print(f"✅ Ingested {df.count()} rows into {table_name}")
