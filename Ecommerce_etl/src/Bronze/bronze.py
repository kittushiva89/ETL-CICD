import sys


PROJECT_ROOT = "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from Bronze.bronzeutils import load_bronze
from Configuration.config import Tables, Raw_path
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()


def run(spark):
    for table in Tables:
        load_bronze(
            spark=spark,
            source_path=f"{Raw_path}/{table}.csv",
            target_table=f"ecommerce.bronzes.{table}"
        )
