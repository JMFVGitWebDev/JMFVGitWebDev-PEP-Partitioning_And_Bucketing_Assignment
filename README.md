# JMFVGitWebDev-PEP-Partitioning_And_Bucketing_Assignment
Practice partitioning and bucketing in PySpark using product sales data. You will write partitioned Parquet data, create a bucketed table, and query both layouts.  The dataset is intentionally small. Focus on understanding the layouts rather than measuring a meaningful performance difference.

Requirements:
- Create a SparkSession with Hive support.
- Create the supplied DataFrame.
- Write partitioned Parquet by category.
- Use overwrite mode.
- Save as products_partitioned.
- Create products_bucketed with 5 buckets on price.
- Use sortBy("price") and saveAsTable().
- Query both layouts with spark.sql().
- Use the required comparison filter.
- Explain partitioning versus bucketing.
- Provide screenshots of code and output.
