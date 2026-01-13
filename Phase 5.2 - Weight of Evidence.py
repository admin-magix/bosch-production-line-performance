# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql import Window

# COMMAND ----------

nominal = spark.read.table("bosch.part_measurements_categorical")

# Do not include null values
nominal = nominal.filter(nominal.Feature_Value.isNotNull() & nominal.Response.isNotNull())
nominal.count()

data = nominal

# COMMAND ----------

# Calculate Weight of Evidence for Line, Station, Feature

for col in ("Line", "Station", "Feature_Value"):
  # Step 1: Group data by category
  grouped_data = (
      data.groupBy([col, 'Response'])
      .agg(F.count("*").alias("Count"))
      .groupBy(col).pivot("Response").agg(F.coalesce(F.first("Count"), F.lit(0)))
  )

  # Fill null values with 0 in the entire DataFrame
  grouped_data = grouped_data.fillna(0)

  # Step 2: Calculate percentage of positive and negative responses
  grouped_data = (
    grouped_data.withColumn("Percentage_Good", F.col("0") / F.sum("0").over(Window.orderBy()))
    .withColumn("Percentage_Fault", F.col("1") / F.sum("1").over(Window.orderBy()))
)

  # Step 3: Calculate WoE for each category
  grouped_data = (
      grouped_data
      .withColumn("WoE", F.log(F.col("Percentage_Fault") / F.col("Percentage_Good")))
  )

  # Step 4: Calculate Information Value (IV)
  grouped_data = (
      grouped_data
      .withColumn("IV", (F.col("Percentage_Fault") - F.col("Percentage_Good")) * F.col("WoE"))
  )

  grouped_data.select(col,"0","1","WoE").filter(grouped_data.WoE.isNotNull()).show()

  # Step 5: Sum up IV for all categories
  IV_total = grouped_data.agg(F.sum("IV").alias("Total_IV")).collect()[0]["Total_IV"]
  print("IV_total for " + str(col) + " is " + str(IV_total))

  # Join the WoE values with the original DataFrame on the category column
  data = data.join(grouped_data.select(col, 'WoE'), col, 'left')
  data = data.withColumnRenamed("WoE", str("WoE" + col))

# COMMAND ----------

display(data.limit(100))

# COMMAND ----------

# Concat Category WoE
nominal = spark.read.table("bosch.path_woe")
data = data.join(nominal, "Id")
data = data.withColumnRenamed("WoE","WoEPath")

# COMMAND ----------

display(normalized.limit(100))

# COMMAND ----------

# Feature Extraction from Nominal
from pyspark.sql import functions as F
grouped = data.groupBy("Id").agg(F.min("WoEStation").alias("MinWoEStation"),
    F.max("WoEStation").alias("MaxWoEStation"),
    F.mean("WoEStation").alias("MeanWoEStation"),
    F.stddev("WoEStation").alias("StdDevWoEStation"), 
    F.expr("percentile_approx(WoEStation, 0.25)").alias("Percentile25WoEStation"),
    F.expr("percentile_approx(WoEStation, 0.5)").alias("MedianWoEStation"),
    F.expr("percentile_approx(WoEStation, 0.75)").alias("Percentile75WoEStation"),
    F.min("WoELine").alias("MinWoELine"),
    F.max("WoELine").alias("MaxWoELine"),
    F.mean("WoELine").alias("MeanWoELine"),
    F.stddev("WoELine").alias("StdDevWoELine"), 
    F.expr("percentile_approx(WoELine, 0.25)").alias("Percentile25WoELine"),  # Calculate 25th percentile
    F.expr("percentile_approx(WoELine, 0.5)").alias("MedianWoELine"),  # Calculate median (50th percentile)
    F.expr("percentile_approx(WoELine, 0.75)").alias("Percentile75WoELine"),
    F.min("WoEPath").alias("MinWoEPath"),
    F.max("WoEPath").alias("MaxWoEPath"),
    F.mean("WoEPath").alias("MeanWoEPath"),
    F.stddev("WoEPath").alias("StdDevWoEPath"), 
    F.expr("percentile_approx(WoEPath, 0.25)").alias("Percentile25WoEPath"),  # Calculate 25th percentile
    F.expr("percentile_approx(WoEPath, 0.5)").alias("MedianWoEPath"),  # Calculate median (50th percentile)
    F.expr("percentile_approx(WoEPath, 0.75)").alias("Percentile75WoEPath"))  

# COMMAND ----------

display(grouped.limit(100))

# COMMAND ----------

grouped.write.format("delta").mode("overwrite").saveAsTable(f"bosch.features_nominal")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bosch.features_numeric