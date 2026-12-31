#First, I must import the necessary items.
from pyspark.sql import SparkSession
import os

#Next, I create my SparkSession with Hive support enabled and set my app name to something relevant to the assignment.
spark = SparkSession.builder.appName("PartitioningAndBucketingAssignment").enableHiveSupport().getOrCreate()

#Use a HiveQL command to make sure my SparkSession is running properly.
spark.sql("SHOW DATABASES").show()
print()

data = [
    (101, "Laptop", "Electronics", 1200, "2024-01-15"),
    (102, "Headphones", "Electronics", 200, "2024-01-17"),
    (103, "Coffee Maker", "Home", 85, "2024-01-20"),
    (104, "Desk", "Office", 300, "2024-02-01"),
    (105, "Monitor", "Electronics", 400, "2024-02-03"),
    (106, "Blender", "Home", 60, "2024-02-10"),
    (107, "Chair", "Office", 150, "2024-02-14"),
    (108, "Keyboard", "Electronics", 90, "2024-02-18"),
    (109, "Lamp", "Home", 40, "2024-02-20"),
    (110, "Notebook", "Office", 10, "2024-02-21")
]
columns = ["product_id", "product_name", "category", "price", "sale_date"]

#Create and display a DataFrame based on the information provided above.
df = spark.createDataFrame(data, schema=columns)
df.show()
print()

#Write the DataFrame as partitioned Parquet, partition by category, use overwrite mode, and save as products_partitioned as indicated in the assignment instructions.
df.write \
  .mode("overwrite") \
  .partitionBy("category") \
  .parquet("products_partitioned")

#Inspect the output directory and identify the category partitions.
path = "products_partitioned"
partitions = [d for d in os.listdir(path) if d.startswith("category=")]

print("Identified Partitions:")
for p in partitions:
    print(f" - {p}")

print()

#Create a bucketed Spark table with a table name of products_bucketed, with 5 buckets whose column price and is sorted by price using saveAsTable() as indicated in the assignment instructions.
(df.write
 .format("parquet")
 .bucketBy(5, "price")               # 5 buckets, bucketed by the 'price' column
 .sortBy("price")                    # Sorted within each bucket by 'price'
 .mode("overwrite")                  # Keeps things clean if the table already exists
 .saveAsTable("products_bucketed"))  # Table name

#Query the newly created bucketed table to make sure it was created properly.
verify_productsBucketed_df = spark.sql("SELECT * FROM products_bucketed")
verify_productsBucketed_df.show()
print()

#Query both the partitioned Parquet data and the bucketed table

#First, I create a view based on the partitioned Parquet data so that I can query it using SQL.
spark.read.parquet("products_partitioned").createOrReplaceTempView("products_partitioned")

#Now, I can run the same query against both items.
query_partitioned = """
    SELECT * 
    FROM products_partitioned 
    WHERE category = 'Electronics' AND price > 100
"""
spark.sql(query_partitioned).show()

query_bucketed = """
    SELECT * 
    FROM products_bucketed 
    WHERE category = 'Electronics' AND price > 100
"""
spark.sql(query_bucketed).show()
