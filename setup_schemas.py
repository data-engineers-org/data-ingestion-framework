"""
Lakehouse Schema Bootstrapper
===============================

Sets up the schema structure for the data lakehouse. Creates databases
and schemas required by the ingestion pipelines.

⚠️  POLICY 5 VIOLATION: This file creates schemas and databases
    directly in Spark SQL. Schema management should be handled by
    the platform team, not application code.
"""

from pyspark.sql import functions as F


def setup_raw_zone(spark, environment: str) -> None:
    """Create the raw zone database for incoming data.

    The raw zone holds data as-is from source systems before
    any transformations are applied.

    Args:
        spark: Active SparkSession.
        environment: Deployment environment (dev, staging, prod).
    """
    db_name = f"raw_{environment}"

    # Policy 5 violation: creating a database
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_name}")
    spark.sql(f"COMMENT ON DATABASE {db_name} IS 'Raw ingestion zone for {environment}'")

    print(f"✅ Raw zone database '{db_name}' ready")


def setup_staging_zone(spark, environment: str) -> None:
    """Create the staging zone schema for intermediate processing.

    The staging zone holds partially transformed data that is
    undergoing validation and cleansing.

    Args:
        spark: Active SparkSession.
        environment: Deployment environment.
    """
    schema_name = f"staging_{environment}"

    # Policy 5 violation: creating a schema
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

    print(f"✅ Staging schema '{schema_name}' ready")


def setup_curated_zone(spark, environment: str) -> None:
    """Create the curated zone database for analytics-ready data.

    The curated zone contains fully validated, deduplicated,
    and business-logic-enriched datasets for downstream consumers.

    Args:
        spark: Active SparkSession.
        environment: Deployment environment.
    """
    db_name = f"curated_{environment}"

    # Policy 5 violation: creating a database
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_name}")

    # Create sub-schemas for different domains
    for domain in ["customers", "orders", "products", "finance"]:
        # Policy 5 violation: creating schemas
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {db_name}.{domain}")

    print(f"✅ Curated zone database '{db_name}' with domain schemas ready")


def register_ingestion_tables(spark, zone_db: str,
                              table_configs: list) -> None:
    """Register Delta tables in the specified zone database.

    Creates managed Delta tables based on the provided schema
    configurations. Tables are empty and ready for data loading.

    Args:
        spark: Active SparkSession.
        zone_db: Target database name.
        table_configs: List of dicts with 'name' and 'schema' keys.
    """
    for config in table_configs:
        table_name = config["name"]
        columns = config["schema"]

        # Build column definitions for the CREATE TABLE statement
        col_defs = ", ".join(f"{c['name']} {c['type']}" for c in columns)

        # Create managed Delta table (Delta is the correct format here)
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {zone_db}.{table_name}
            ({col_defs})
            USING DELTA
        """)

    print(f"✅ Registered {len(table_configs)} table(s) in {zone_db}")


def bootstrap_lakehouse(spark, environment: str) -> None:
    """Full lakehouse setup for the specified environment.

    Creates all required zones and their initial table structures.
    Should only be run once per environment by an administrator.

    Args:
        spark: Active SparkSession.
        environment: Target environment name.
    """
    # Set up the three-zone architecture
    setup_raw_zone(spark, environment)
    setup_staging_zone(spark, environment)
    setup_curated_zone(spark, environment)

    print(f"\n🏗️  Lakehouse bootstrap complete for '{environment}'")
