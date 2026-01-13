# Databricks notebook source
# Load numeric data
table_name = "bosch.numeric"
numeric = spark.sql(f"SELECT * FROM {table_name}")
# Save as delta table
numeric.write.format("delta").mode("overwrite").saveAsTable(f"bosch.delta_numeric")

# COMMAND ----------

numeric = spark.read.table("bosch.delta_numeric")
display(numeric.limit(1000))

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bosch.delta_numeric

# COMMAND ----------

numeric = spark.read.table("bosch.delta_numeric")
display(numeric.limit(1000))

# COMMAND ----------

# Load numeric data
table_name = "bosch.date"
numeric = spark.sql(f"SELECT * FROM {table_name}")
# Save as delta table
numeric.write.format("delta").mode("overwrite").saveAsTable(f"bosch.delta_date")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bosch.delta_date

# COMMAND ----------

# Load numeric data
table_name = "bosch.categorical"
categorical = spark.sql(f"SELECT * FROM {table_name}")
# Save as delta table
categorical.write.format("delta").mode("overwrite").saveAsTable(f"bosch.delta_categorical")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bosch.delta_categorical