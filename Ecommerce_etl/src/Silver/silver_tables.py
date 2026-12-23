
import sys 
PROJECT_ROOT = "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from Configuration.config import DQ_RULES
from Configuration.schema_config import column_types
from Silver.casting import apply_casts as cast_columns
from Silver.dq_validator import validate
from Silver.dedupliaction import remove_duplicates
from Silver.product_category_join import product_category_join
from Silver.trimming import clean_string_columns




BRONZE_TABLES = {
    "customers": "customers",
    "sellers": "seller",
    "reviews": "order_review",
    "products": "products",
    "orders": "orders",
    "payments": "order_payments",
    "order_items": "order_items",
}


def run_silver(spark):

    for table_name, rules in DQ_RULES.items():

        bronze_table = BRONZE_TABLES[table_name]

        df = spark.read.table(
            f"ecommerce.bronzes.{bronze_table}"
        )

      
        df = df.withColumnRenamed(
            "ingestion_timestamp",
            "_ingestion_timestamp"
        )
        df=clean_string_columns(df)

      
        df = cast_columns(
            df,
            table_name,
            column_types
        )

      
        valid_df, invalid_df = validate(
            df,
            rules
        )

        valid_df = remove_duplicates(
            valid_df,
            rules["pk"],
            "_ingestion_timestamp"
        )
        if table_name == "products":
            valid_df = product_category_join(
                spark,
                valid_df
            )

        # Silver
        valid_df.write \
            .format("delta")\
            .option("mergeSchema", "true") \
            .mode("overwrite") \
            .saveAsTable(f"ecommerce.silvers.{table_name}")
            
              
            

        # Quarantine
        invalid_df.write \
            .format("delta")\
            .option("mergeSchema", "true") \
            .mode("overwrite") \
            .saveAsTable(f"ecommerce.quarnite.{table_name}")

            
               
            