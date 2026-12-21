{
  "name": "bronze_pipeline",
  "tasks": [
    {
      "task_key": "bronze_customers",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_customers.py"
      }
    },
    {
      "task_key": "bronze_orders",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_orders.py"
      }
    },
    {
      "task_key": "bronze_order_items",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_order_items.py"
      }
    },
    {
      "task_key": "bronze_order_payments",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_order_payments.py"
      }
    },
    {
      "task_key": "bronze_order_reviews",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_order_reviews.py"
      }
    },
    {
      "task_key": "bronze_products",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_products.py"
      }
    },
    {
      "task_key": "bronze_seller",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_seller.py"
      }
    },
    {
      "task_key": "bronze_product_category_translation",
      "spark_python_task": {
        "python_file": "/Workspace/Users/shivakrishna6687@gmail.com/Drafts/ETL/Bronze/bronze_product_category_translation.py"
      }
    }
  ]
}