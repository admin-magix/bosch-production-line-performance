# Databricks notebook source
data = spark.read.table("bosch.part_measurements")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### SEQUINCE CATEGORY PER PART

# COMMAND ----------

# Do not include null values
data = data.filter(data.Feature_Value.isNotNull() & data.Measurement_Date.isNotNull() & data.Response.isNotNull())
data.count()

# COMMAND ----------

# Only for test data
data = data.filter(data.Feature_Value.isNotNull() & data.Measurement_Date.isNotNull())
data = data.filter(data.Response.isNull())
data.count()

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum as sum_func, when, expr, lit, coalesce

# Group by part and station, then pivot
grouped = data.groupBy("Id", "Station").agg(F.count("*").alias("Value_Count"))
pivot_stations = grouped.groupBy("Id").pivot("Station").agg(F.first("Value_Count"))
pivot_stations = pivot_stations.orderBy(data.Id)

# Make sure that each station is included 
columns = ['S0', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12', 'S13', 'S14', 'S15', 'S16', 'S17', 'S18', 'S19', 'S20', 'S21', 'S22', 'S23', 'S24', 'S25', 'S26', 'S27', 'S28', 'S29', 'S30', 'S31', 'S32', 'S33', 'S34', 'S35', 'S36', 'S37', 'S38', 'S39', 'S40', 'S41', 'S42', 'S43', 'S44', 'S45', 'S46', 'S47', 'S48', 'S49', 'S50', 'S51']

for column in columns:
  if column not in pivot_stations.columns:
    # Add a new column with 0s
    pivot_stations = pivot_stations.withColumn(column, lit(0))

# Order by station
sortedColumns = ['Id', 'S0', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12', 'S13', 'S14', 'S15', 'S16', 'S17', 'S18', 'S19', 'S20', 'S21', 'S22', 'S23', 'S24', 'S25', 'S26', 'S27', 'S28', 'S29', 'S30', 'S31', 'S32', 'S33', 'S34', 'S35', 'S36', 'S37', 'S38', 'S39', 'S40', 'S41', 'S42', 'S43', 'S44', 'S45', 'S46', 'S47', 'S48', 'S49', 'S50', 'S51']

pivot_stations = pivot_stations.select(sortedColumns)

# Replace non-null values with 1 and null values with 0
from pyspark.sql.functions import coalesce, col, expr, when

# Iterate through the specified columns and apply the transformation
for column in pivot_stations.columns[1:]:
    pivot_stations = pivot_stations.withColumn(column, F.when(F.col(column).isNull(), 0).otherwise(1))

# Add a Sequence column (the stations that each part passes)
from pyspark.sql import functions as F

df = pivot_stations.withColumn(
    "Sequence",
    F.concat_ws("", *[F.col(col).cast("string") for col in pivot_stations.columns[1:]])
)
pivot_stations = pivot_stations.withColumn(
    "Sequence",
    F.concat_ws("", *[F.col(col).cast("string") for col in pivot_stations.columns[1:]])
)

# Count the occurrences of each sequence
sequence_counts = df.groupBy("Sequence").count()

# Join the original DataFrame with the sequence counts
df = df.join(sequence_counts, "Sequence")

# df = df.drop("Sequence")
df = df.orderBy(F.desc("count"))

# COMMAND ----------

pivot_stations.limit(100).toPandas()

# COMMAND ----------

from pyspark.sql.window import Window

# Select distinct combinations
df = df.drop("Id")
df = df.distinct()
# Add a new column starting from 0 with 'P' (path) attached
# df = df.withColumn("Path", F.concat(F.lit("P"), (F.monotonically_increasing_id() ).cast("string")))
# Define a window specification
windowSpec = Window.orderBy(F.lit(""))
df = df.withColumn("Path", F.concat(F.lit("P"), F.row_number().over(windowSpec).cast("string")))

df = df.select("Sequence", "Path")

# COMMAND ----------

display(df)

# COMMAND ----------

# Join the original DataFrame with the sequence counts
result = pivot_stations.join(df, "Sequence")
result = result.select("Id", "Path")

# COMMAND ----------

result.toPandas()

# COMMAND ----------

# MAGIC %md
# MAGIC ###### Find WoE for the category

# COMMAND ----------

response = (data.groupBy(["Id", 'Response']).agg(F.first("Response")))
result = result.join(response, "Id")
result = result.drop("first(Response)")

# COMMAND ----------

# Calculate Weight of Evidence for Line, Station, Feature

from pyspark.sql import functions as F

data = result
col = "Path"
# Step 1: Group data by category
grouped_data = (
    data.groupBy([col, 'Response'])
  .agg(F.count("*").alias("Count"))
  .groupBy(col).pivot("Response").agg(F.coalesce(F.first("Count"), F.lit(0)))
)

# Fill null values with 0 in the entire DataFrame
grouped_data = grouped_data.fillna(0)

grouped_data = grouped_data.withColumn("Total", F.col("0") + F.col("1"))

# Step 2: Calculate percentage of positive and negative responses
grouped_data = (
    grouped_data
    .withColumn("Percentage_Fault", F.col("1") / F.col("Total") * 100)
    .withColumn("Percentage_Good", F.col("0") / F.col("Total") * 100)
)

# Step 3: Calculate WoE for each category
# Add a small constant to avoid division by zero when calculating WoE
eps = 1e-10
grouped_data = (
    grouped_data
    .withColumn("WoE", F.log(F.col("Percentage_Fault") + eps / F.col("Percentage_Good") + eps))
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

# COMMAND ----------

grouped_data.select("Path", "WoE").toPandas()

# COMMAND ----------

grouped_data.filter(grouped_data.WoE.isNull()).count()

# COMMAND ----------

woe = result.join(grouped_data.select("Path", "WoE"), "Path")

# COMMAND ----------

woe.toPandas()

# COMMAND ----------

# Save results in a delta table
woe.write.format("delta").mode("overwrite").saveAsTable(f"bosch.path_woe")

# COMMAND ----------

# for test
result.write.format("delta").mode("overwrite").saveAsTable(f"bosch.path_woe_test")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### VISUALIZATION

# COMMAND ----------

data = data.filter(data.Feature_Value.isNotNull() & data.Measurement_Date.isNotNull() & data.Response.isNotNull())

# COMMAND ----------

# Count number of measurements per part, station

from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum as sum_func, when, expr

grouped = data.groupBy("Id", "Station").agg(F.count("*").alias("Value_Count"))
pivot_stations = grouped.groupBy("Id").pivot("Station").agg(F.first("Value_Count"))
pivot_stations = pivot_stations.orderBy(data.Id)

from pyspark.sql.functions import when, lit

columns = ['S0', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12', 'S13', 'S14', 'S15', 'S16', 'S17', 'S18', 'S19', 'S20', 'S21', 'S22', 'S23', 'S24', 'S25', 'S26', 'S27', 'S28', 'S29', 'S30', 'S31', 'S32', 'S33', 'S34', 'S35', 'S36', 'S37', 'S38', 'S39', 'S40', 'S41', 'S42', 'S43', 'S44', 'S45', 'S46', 'S47', 'S48', 'S49', 'S50', 'S51']

for column in columns:
  if column not in pivot_stations.columns:
    # Add a new column with 0s
    pivot_stations = pivot_stations.withColumn(column, lit(0))

# Order by station
sortedColumns = ['S0', 'S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9', 'S10', 'S11', 'S12', 'S13', 'S14', 'S15', 'S16', 'S17', 'S18', 'S19', 'S20', 'S21', 'S22', 'S23', 'S24', 'S25', 'S26', 'S27', 'S28', 'S29', 'S30', 'S31', 'S32', 'S33', 'S34', 'S35', 'S36', 'S37', 'S38', 'S39', 'S40', 'S41', 'S42', 'S43', 'S44', 'S45', 'S46', 'S47', 'S48', 'S49', 'S50', 'S51']

pivot_stations = pivot_stations.select(sortedColumns)

# Replace non-null values with 1 and null values with 0
from pyspark.sql.functions import coalesce, col, expr, when

# Iterate through the specified columns and apply the transformation
for column in pivot_stations.columns[0:]:
    pivot_stations = pivot_stations.withColumn(column, F.when(F.col(column).isNull(), 0).otherwise(1))

df = pivot_stations.withColumn(
    "Sequence",
    F.concat_ws("", *[F.col(col).cast("string") for col in pivot_stations.columns])
)
# Count the occurrences of each sequence
sequence_counts = df.groupBy("Sequence").count()

# Join the original DataFrame with the sequence counts
df = df.join(sequence_counts, "Sequence")

df = df.drop("Sequence")
from pyspark.sql import functions as F
df = df.orderBy(F.desc("count"))

# COMMAND ----------

# Select distinct combinations
df = df.distinct()
df.count()

# COMMAND ----------

df = df.orderBy(F.desc("count"))
top_100_df = df.limit(100)
top_100_df.toPandas()

# COMMAND ----------

import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt
from matplotlib.colors import ListedColormap

# Select the top 100 rows
top_100_df = top_100_df.drop("count")
top_100_df = top_100_df.toPandas()

# Define custom colors
custom_colors = ['#F8DE7E', 'white']

# Create a custom colormap
custom_cmap = ListedColormap(custom_colors)

# Create a binary heatmap
plt.figure(figsize=(20, 16))
sns.heatmap(top_100_df, cmap=custom_cmap, cbar=False, annot=False, fmt='d')

# Set labels and title
plt.xlabel('Stations')
plt.ylabel('Paths')
plt.title('Unique Paths Visualization')

# Customize the ticks to remove them
# plt.xticks([])
# plt.yticks([])

# Show the plot
plt.show()
