# Databricks notebook source
import time
start_time = time.time()

# COMMAND ----------

numeric = spark.read.table("bosch.part_measurements")

# COMMAND ----------

numeric = numeric.distinct()
numeric.count()

# COMMAND ----------

numeric = numeric.filter(numeric.Feature_Value.isNotNull() & numeric.Measurement_Date.isNotNull())
numeric.count()

# COMMAND ----------

data = numeric

# COMMAND ----------

# MAGIC %md
# MAGIC #### Feature Ectraction

# COMMAND ----------

# MAGIC %md
# MAGIC STATION FEATURE EXTRACTION

# COMMAND ----------

# Count number of measurements per part, station

from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum as sum_func, when, expr

grouped = data.groupBy("Id", "Station").agg(F.count("*").alias("Value_Count"))
pivot_stations = grouped.groupBy("Id").pivot("Station").agg(F.first("Value_Count"))
pivot_stations = pivot_stations.orderBy(data.Id)

# Count total number of features
pivot_stations = pivot_stations.withColumn("CountFeatures", sum([when(col(column).isNotNull(), col(column)).otherwise(0) for column in pivot_stations.columns[1:]]))

# Order by station
sortedColumns = ['Id', 'S0', 'S5', 'S7', 'S8', 'S12', 'S13', 'S15', 'S17', 'S19', 'S20', 'S24', 'S25', 'S26', 'S27', 'S28', 'S29', 'S33', 'S34', 'S35', 'S36', 'S37', 'S38', 'S40', 'S41', 'S44', 'S45', 'S48', 'S50', 'S51', 'CountFeatures']

pivot_stations = pivot_stations.select(sortedColumns)

# COMMAND ----------

pivot_stations.limit(100).toPandas()

# COMMAND ----------

# Use the coalesce function to find the first not null value column = starting stations

from pyspark.sql.functions import coalesce, col
import pyspark.sql.functions as psf

# Add the first not null value column as a new column
first_not_null_column = coalesce(*[col(column) for column in pivot_stations.columns[1:-1]])
pivot_stations = pivot_stations.withColumn("StartStation", first_not_null_column)
cond = "psf.when" + ".when".join(["(psf.col('" + c + "') == psf.col('StartStation'), psf.lit('" + c + "'))" for c in pivot_stations.columns])
pivot_stations = pivot_stations.withColumn("StartStation_Id", eval(cond))

# Add the last not null value column as a new column
last_not_null_column = coalesce(*[col(column) for column in pivot_stations.columns[::-1][3:]])
pivot_stations = pivot_stations.withColumn("EndStation", last_not_null_column)
cond = "psf.when" + ".when".join(["(psf.col('" + c + "') == psf.col('EndStation'), psf.lit('" + c + "'))" for c in pivot_stations.columns[::-1][3:]])
pivot_stations = pivot_stations.withColumn("EndStation_Id", eval(cond))

# Drop not needed columns
pivot_stations = pivot_stations.drop("StartStation")
pivot_stations = pivot_stations.drop("EndStation")

# COMMAND ----------

# Find min/max date per id
from pyspark.sql import functions as F

minmax = data.groupBy("Id") \
    .agg(
        F.min("Measurement_Date").alias("MinDate"),
        F.max("Measurement_Date").alias("MaxDate")
    )                    
pivot_stations = pivot_stations.join(minmax,pivot_stations.Id ==  minmax.Id,"left")  
pivot_stations = pivot_stations.drop(minmax.Id)      
pivot_stations = pivot_stations.withColumn("Duration", F.col("MaxDate") - F.col("MinDate"))

# Move the desired column to the first position
new_columns_order = ['Id'] + [col for col in pivot_stations.columns if col != 'Id']
pivot_stations = pivot_stations.select(*new_columns_order)

# COMMAND ----------

data = data.withColumnRenamed("Id", "Id_Second")

# COMMAND ----------

# Find min time station = the station with the minimum measurement date
pivot_stations = pivot_stations.alias("A").join(data.alias("B"), (F.col("A.Id") == F.col("B.Id_Second")) & (F.col("A.MinDate") == F.col("B.Measurement_Date")), "inner")
pivot_stations = pivot_stations.drop("Line", "Response", "Feature_Name", "Feature_Type", "Feature_Value",	"Feature_Date", "Measurement_Date", "Id_Second")
pivot_stations = pivot_stations.withColumnRenamed("Station","MinTimeStation")

# COMMAND ----------

pivot_stations = pivot_stations.distinct()

# COMMAND ----------

# Find max time station = the station with the maximum measurement date
pivot_stations = pivot_stations.alias("A").join(data.alias("B"), (F.col("A.Id") == F.col("B.Id_Second")) & (F.col("A.MaxDate") == F.col("B.Measurement_Date")), "inner")
pivot_stations = pivot_stations.drop("Line", "Response", "Feature_Name", "Feature_Type", "Feature_Value",	"Feature_Date", "Measurement_Date", "Id_Second")
pivot_stations = pivot_stations.withColumnRenamed("Station","MaxTimeStation")

# COMMAND ----------

pivot_stations = pivot_stations.distinct()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql import functions as F
# Define a window specification to partition by "Id" 
window_spec = Window.partitionBy("Id").orderBy("Id")
# Add a row number column within each group
df_with_row_number = pivot_stations.withColumn("row_number", F.row_number().over(window_spec))
# Filter rows where row_number is 1 to get the first row of each group
pivot_stations = df_with_row_number.filter(F.col("row_number") == 1).drop("row_number")

# COMMAND ----------

# Replace non-null values with 1 and null values with 0
from pyspark.sql.functions import coalesce, col, expr, when

# Iterate through the specified columns and apply the transformation
for column in pivot_stations.columns[1:-8]:
    pivot_stations = pivot_stations.withColumn(column, F.when(F.col(column).isNull(), 0).otherwise(1))

# COMMAND ----------

# Path = count stations
from pyspark.sql import functions as F

pivot_stations = pivot_stations.withColumn("StationsCount", 
    sum(F.when(F.col(col_name) == 1, 1).otherwise(0) for col_name in pivot_stations.columns)
)

# COMMAND ----------

# MAGIC %md
# MAGIC LINE FEATURE EXTRACTION

# COMMAND ----------

data = numeric

# COMMAND ----------

# NEXT: ADD LINE COLUMNS

from pyspark.sql import functions as F
from pyspark.sql.functions import coalesce, col
import pyspark.sql.functions as psf

grouped = data.groupBy("Id", "Line").agg(F.count("*").alias("Value_Count"))
pivot_lines = grouped.groupBy("Id").pivot("Line").agg(F.first("Value_Count"))

first_not_null_column = coalesce(*[col(column) for column in pivot_lines.columns[1:]])

# Add the first not null value column as a new column
pivot_lines = pivot_lines.withColumn("StartLine", first_not_null_column)
cond = "psf.when" + ".when".join(["(psf.col('" + c + "') == psf.col('StartLine'), psf.lit('" + c + "'))" for c in pivot_lines.columns])
pivot_lines = pivot_lines.withColumn("StartLine_Id", eval(cond))

# Add the last not null value column as a new column
last_not_null_column = coalesce(*[col(column) for column in pivot_lines.columns[::-1][2:]])
pivot_lines = pivot_lines.withColumn("EndLine", last_not_null_column)
cond = "psf.when" + ".when".join(["(psf.col('" + c + "') == psf.col('EndLine'), psf.lit('" + c + "'))" for c in pivot_lines.columns[::-1][2:]])
pivot_lines = pivot_lines.withColumn("EndLine_Id", eval(cond))

# Replace non-null values with 1 and null values with 0
from pyspark.sql.functions import coalesce, col, expr, when

# Iterate through the specified columns and apply the transformation
for column in pivot_lines.columns[1:-4]:
    pivot_lines = pivot_lines.withColumn(column, F.when(F.col(column).isNull(), 0).otherwise(1))

# Add count of lines
# Path = count stations
from pyspark.sql import functions as F

pivot_lines = pivot_lines.withColumn("LinesCount", 
    sum(F.when(F.col(col_name) == 1, 1).otherwise(0) for col_name in pivot_lines.columns)
)

pivot_lines = pivot_lines.drop("StartLine", "EndLine")

# COMMAND ----------

pivot_lines = pivot_lines.withColumnRenamed("Id", "Id_Second")

# COMMAND ----------

pivot_stations = pivot_stations.join(pivot_lines,pivot_stations.Id ==  pivot_lines.Id_Second,"left").drop("Id_Second")

# COMMAND ----------

df = pivot_stations

# COMMAND ----------

from pyspark.sql import functions as F

# Min and max features per station
# Min and max date per station
grouped = data.groupBy("Id", "Station").agg(F.min("Feature_Value").alias("MinFeature_Value"),F.max("Feature_Value").alias("MaxFeature_Value"),F.min("Measurement_Date").alias("MinDate"),F.max("Measurement_Date").alias("MaxDate"))       
pivot_stations = grouped.groupBy("Id").pivot("Station").agg(F.first("MinFeature_Value").alias("MinFeatureValue"),F.first("MaxFeature_Value").alias("MaxFeatureValue"),F.first("MinDate").alias("MinDate"),F.first("MaxDate").alias("MaxDate"))
pivot_stations = pivot_stations.withColumnRenamed("Id", "Id_Station")

# Min and max features per line
# Min and max date per line
grouped = data.groupBy("Id", "Line").agg(F.min("Feature_Value").alias("MinFeature_Value"),F.max("Feature_Value").alias("MaxFeature_Value"),F.min("Measurement_Date").alias("MinDate"),F.max("Measurement_Date").alias("MaxDate"))       
pivot_lines = grouped.groupBy("Id").pivot("Line").agg(F.first("MinFeature_Value").alias("MinFeatureValue"),F.first("MaxFeature_Value").alias("MaxFeatureValue"),F.first("MinDate").alias("MinDate"),F.first("MaxDate").alias("MaxDate"))
pivot_lines = pivot_lines.withColumnRenamed("Id", "Id_Line")

# COMMAND ----------

# Join
df = df.join(pivot_stations,df.Id ==  pivot_stations.Id_Station,"inner").drop("Id_Station")
df = df.join(pivot_lines,df.Id ==  pivot_lines.Id_Line,"inner").drop("Id_Line")

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable(f"bosch.features_numeric")

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE bosch.features_numeric

# COMMAND ----------

import time
end_time = time.time()

# COMMAND ----------

end_time - start_time