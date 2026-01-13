# Databricks notebook source
# import modules
from functools import reduce
from pyspark.sql import DataFrame

# TRAIN DATE
i = 0
while i <= 5:
    try:
        # File location and type
        file_location = "/FileStore/tables/train_date_chunk"+str(i)+".csv"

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

        if i == 0:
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

# TEST DATE
i = 0
while i <= 5:
    try:
        # File location and type
        file_location = "/FileStore/tables/test_date_chunk"+str(i)+".csv"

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

for col_name in df_complete.columns[1:]:
    df_complete = df_complete.withColumn(col_name, col(col_name).cast('float'))
df_complete = df_complete.withColumn("Id",col("Id").cast("int"))

# COMMAND ----------

# With this registered as a temp view, it will only be available to this particular notebook. If you'd like other users to be able to query this table, you can also create a table from the DataFrame.
# Once saved, this table will persist across cluster restarts as well as allow various users across different notebooks to query this data.
# To do so, choose your table name and uncomment the bottom line.

permanent_table_name = "date"
db = 'bosch'

df_complete.write.format("parquet").saveAsTable(db + '.' + permanent_table_name)