import logging
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = "/Workspace/Users/shivakrishna6687@gmail.com/ETL-CICD/Ecommerce_etl/src"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from Configuration.config import DQ_RULES, Raw_path, Tables
from Silver.silver_tables import BRONZE_TABLES


logger = logging.getLogger(__name__)

STAGING_REQUIRED_COLUMNS = {
    "customers": ["customer_id"],
    "seller": ["seller_id"],
    "order_review": ["review_id", "order_id"],
    "products": ["product_id"],
    "product_category_translation": [
        "product_category_name",
        "product_category_name_english",
    ],
    "orders": ["order_id", "customer_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_items": ["order_id", "order_item_id"],
}

GOLD_OUTPUTS = {
    "customer_analytics": (
        [
            "customer_id",
            "customer_state",
            "total_orders",
            "total_spent",
            "avg_payment_value",
            "products_purchased",
            "avg_review_score",
            "avg_delivery_days",
            "order_date",
            "last_purchase_date",
        ],
        ["customer_id"],
    ),
    "payment_analytics": (
        [
            "payment_type",
            "total_orders",
            "total_revenue",
            "avg_payment",
            "avg_installments",
        ],
        ["payment_type"],
    ),
    "sales_analytics": (
        [
            "order_date",
            "product_category",
            "total_orders",
            "total_customers",
            "revenue",
            "units_sold",
            "avg_sell_price",
            "avg_review_score",
        ],
        ["order_date", "product_category"],
    ),
}


def _require_columns(df, expected_columns, layer, table_name):
    missing_columns = sorted(set(expected_columns) - set(df.columns))
    if missing_columns:
        raise ValueError(
            f"{layer} validation failed for {table_name}: "
            f"missing columns {missing_columns}"
        )


def _count(df):
    return df.count()


def _key_columns(primary_key):
    if isinstance(primary_key, str):
        return [primary_key]
    return list(primary_key or [])


def _validate_unique_keys(
    df,
    key_columns,
    layer,
    table_name,
    allow_null_keys=False,
):
    if not key_columns:
        raise ValueError(
            f"{layer} validation failed for {table_name}: no key columns configured"
        )

    _require_columns(df, key_columns, layer, table_name)
    if not allow_null_keys:
        null_condition = F.lit(False)
        for key in key_columns:
            null_condition = null_condition | F.col(key).isNull()

        if df.filter(null_condition).limit(1).count():
            raise ValueError(
                f"{layer} validation failed for {table_name}: "
                f"null values found in key columns {key_columns}"
            )

    duplicates_exist = (
        df.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicates_exist:
        raise ValueError(
            f"{layer} validation failed for {table_name}: "
            f"duplicate key values found in {key_columns}"
        )


def validate_staging(df, table_name, source_path):
    required_columns = STAGING_REQUIRED_COLUMNS[table_name]
    _require_columns(df, required_columns, "Staging", table_name)
    row_count = _count(df)
    if row_count == 0:
        raise ValueError(
            f"Staging validation failed for {table_name}: "
            f"{source_path} contains no data rows"
        )

    logger.info(
        "Staging validation passed: table=%s rows=%d source=%s",
        table_name,
        row_count,
        source_path,
    )
    return row_count


def validate_bronze(spark, target_table, source_count, table_name):
    df = spark.table(target_table)
    _require_columns(
        df,
        ["ingestion_timestamp", "source_file"],
        "Bronze",
        table_name,
    )
    actual_count = _count(df)
    if actual_count != source_count:
        raise ValueError(
            f"Bronze validation failed for {table_name}: "
            f"staging rows={source_count}, bronze rows={actual_count}"
        )

    logger.info(
        "Bronze validation passed: table=%s rows=%d",
        target_table,
        actual_count,
    )


def validate_silver(spark, table_name, bronze_table, primary_key):
    valid_table = f"ecommerce.silvers.{table_name}"
    quarantine_table = f"ecommerce.quarnite.{table_name}"
    bronze_df = spark.table(bronze_table)
    key_columns = _key_columns(primary_key)
    bronze_count = _count(bronze_df)
    valid_df = spark.table(valid_table)
    quarantine_df = spark.table(quarantine_table)
    valid_count = _count(valid_df)
    quarantine_count = _count(quarantine_df)

    if valid_count == 0:
        raise ValueError(
            f"Silver validation failed for {table_name}: "
            "no valid rows were written"
        )
    unaccounted_rows = bronze_count - valid_count - quarantine_count
    duplicate_rows = bronze_count - bronze_df.select(*key_columns).distinct().count()
    if unaccounted_rows < 0 or unaccounted_rows > duplicate_rows:
        raise ValueError(
            f"Silver validation failed for {table_name}: "
            f"bronze rows={bronze_count}, valid rows={valid_count}, "
            f"quarantined rows={quarantine_count}, unaccounted "
            f"rows={unaccounted_rows} exceed the {duplicate_rows} "
            f"duplicate-key rows deduplication may drop"
        )

    _validate_unique_keys(
        valid_df,
        _key_columns(primary_key),
        "Silver",
        table_name,
    )
    _require_columns(
        quarantine_df,
        ["dq_failure_reason"],
        "Silver quarantine",
        table_name,
    )
    if quarantine_df.filter(
        F.col("dq_failure_reason").isNull()
        | (F.trim(F.col("dq_failure_reason")) == "")
    ).limit(1).count():
        raise ValueError(
            f"Silver validation failed for {table_name}: "
            "quarantined rows must include a failure reason"
        )

    logger.info(
        "Silver validation passed: table=%s valid_rows=%d quarantined_rows=%d",
        valid_table,
        valid_count,
        quarantine_count,
    )


def validate_gold(spark, table_name):
    expected_columns, key_columns = GOLD_OUTPUTS[table_name]
    full_table_name = f"ecommerce.golds.{table_name}"
    df = spark.table(full_table_name)
    _require_columns(df, expected_columns, "Gold", table_name)
    row_count = _count(df)
    if row_count == 0:
        raise ValueError(
            f"Gold validation failed for {table_name}: output table is empty"
        )
    _validate_unique_keys(
        df,
        key_columns,
        "Gold",
        table_name,
        allow_null_keys=table_name == "sales_analytics",
    )
    if table_name == "sales_analytics" and df.filter(
        F.col("order_date").isNull()
    ).limit(1).count():
        raise ValueError(
            "Gold validation failed for sales_analytics: null order_date values found"
        )

    logger.info(
        "Gold validation passed: table=%s rows=%d",
        full_table_name,
        row_count,
    )


def validate_silver_sales_fact(spark):
    table_name = "sales_fact"
    full_table_name = "ecommerce.silvers.sales_fact"
    df = spark.table(full_table_name)
    _require_columns(
        df,
        [
            "order_id",
            "customer_id",
            "product_id",
            "seller_id",
            "order_date",
            "payment_type",
            "product_category",
            "price",
            "freight",
            "payment_value",
        ],
        "Silver",
        table_name,
    )
    row_count = _count(df)
    if row_count == 0:
        raise ValueError("Silver validation failed for sales_fact: output is empty")
    if df.filter(F.col("order_id").isNull()).limit(1).count():
        raise ValueError(
            "Silver validation failed for sales_fact: null order_id values found"
        )

    logger.info(
        "Silver validation passed: table=%s rows=%d",
        full_table_name,
        row_count,
    )


def validate_pipeline(spark):
    for table_name in Tables:
        source_path = f"{Raw_path}/{table_name}.csv"
        source_df = (
            spark.read
            .option("header", True)
            .csv(source_path)
        )
        source_count = validate_staging(source_df, table_name, source_path)
        validate_bronze(
            spark,
            f"ecommerce.bronzes.{table_name}",
            source_count,
            table_name,
        )

    for table_name, rules in DQ_RULES.items():
        bronze_table = f"ecommerce.bronzes.{BRONZE_TABLES[table_name]}"
        validate_silver(
            spark,
            table_name,
            bronze_table,
            rules.get("pk"),
        )

    validate_silver_sales_fact(spark)
    for table_name in GOLD_OUTPUTS:
        validate_gold(spark, table_name)

    logger.info("ETL validation passed for staging, Bronze, Silver, and Gold")


def main():
    validate_pipeline(SparkSession.builder.getOrCreate())


if __name__ == "__main__":
    main()
