# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This notebook will show you how to create and query a table or DataFrame that you uploaded to DBFS. [DBFS](https://docs.databricks.com/user-guide/dbfs-databricks-file-system.html) is a Databricks File System that allows you to store data for querying inside of Databricks. This notebook assumes that you have a file already inside of DBFS that you would like to read from.
# MAGIC
# MAGIC This notebook is written in **Python** so the default cell type is Python. However, you can use different languages by using the `%LANGUAGE` syntax. Python, Scala, SQL, and R are all supported.

# COMMAND ----------

# import modules
from functools import reduce
from pyspark.sql import DataFrame

# TRAIN NUMERIC
i = 2
while i <= 21:
    try:
        # File location and type
        file_location = "/FileStore/tables/train_numeric_"+str(i)+".csv"

        file_type = "csv"
        # CSV options
        infer_schema = "false"
        first_row_is_header = "true"
        delimiter = ","

        # The applied options are for CSV files. For other file types, these will be ignored.
        df = spark.read.format(file_type) \
              .option("inferSchema", infer_schema) \
              .option("header", first_row_is_header) \
              .option("sep", delimiter) \
              .load(file_location)

        if i == 2:
            df_initial = df
            i = i + 1
            continue

        i = i + 1

        # create list of dataframes
        dfs = [df_initial, df]

        # create merged dataframe
        df_complete = reduce(DataFrame.unionAll, dfs)

        df_initial = df_complete

    except: pass

# COMMAND ----------

rows = df_complete.count()
print(f"DataFrame Rows count : {rows}")

# COMMAND ----------

# import modules
from functools import reduce
from pyspark.sql import DataFrame

# TEST NUMERIC
i = 2
df_initial = df_complete
while i <= 21:
    try:
        # File location and type
        file_location = "/FileStore/tables/test_numeric_"+str(i)+".csv"

        file_type = "csv"
        # CSV options
        infer_schema = "false"
        first_row_is_header = "true"
        delimiter = ","

        # The applied options are for CSV files. For other file types, these will be ignored.
        df = spark.read.format(file_type) \
              .option("inferSchema", infer_schema) \
              .option("header", first_row_is_header) \
              .option("sep", delimiter) \
              .load(file_location)

        i = i + 1

        # create list of dataframes
        dfs = [df_initial, df]

        # create merged dataframe
        df_complete = reduce(DataFrame.unionAll, dfs)

        df_initial = df_complete

    except: pass

# COMMAND ----------

rows = df_complete.count()
print(f"DataFrame Rows count : {rows}")

# COMMAND ----------

# Change columns type
from pyspark.sql.functions import col

for col_name in df_complete.columns[1:-1]:
    df_complete = df_complete.withColumn(col_name, col(col_name).cast('float'))
df_complete = df_complete.withColumn("Id",col("Id").cast("int"))
df_complete = df_complete.withColumn("Response",col("Response").cast("int"))

# COMMAND ----------

# With this registered as a temp view, it will only be available to this particular notebook. If you'd like other users to be able to query this table, you can also create a table from the DataFrame.
# Once saved, this table will persist across cluster restarts as well as allow various users across different notebooks to query this data.
# To do so, choose your table name and uncomment the bottom line.

permanent_table_name = "numeric"
db = 'bosch'

df_complete.write.format("parquet").saveAsTable(db + '.' + permanent_table_name)