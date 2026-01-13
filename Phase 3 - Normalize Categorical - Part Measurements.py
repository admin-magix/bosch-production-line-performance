# Databricks notebook source
categorical = spark.read.table("bosch.delta_categorical")
date = spark.read.table("bosch.delta_date")
numeric = spark.read.table("bosch.delta_numeric").select("Id", "Response")
categorical = categorical.join(numeric, (categorical["Id"] == numeric["Id"]),"left")
categorical = categorical.drop(numeric.Id)

# COMMAND ----------


from pyspark.sql.functions import col
from pyspark.sql.functions import col, split, concat, lit, substring, when

def transform_column(column):

  line = column.split("_")[0]
  station = column.split("_")[1]
  feature = column.split("_")[2]
  feature_number = column.split("_")[2][1:]
  date_number = int(feature_number) + 1
  date_column = line + '_' + station + '_' + 'D' + str(date_number)

  categorical_sample = categorical.select("Id", column, "Response")
  categorical_sample = categorical_sample.filter(categorical_sample[column].isNotNull())

  try:
    categorical_date = date.select("Id", date_column)
  # except: # Do not include rows where date measurements are null
  #   categorical_date = date.select("Id")
  #   categorical_date = categorical_date.withColumn(date_column, lit(None))
  except:
    return None
  
  final = categorical_sample.join(categorical_date, (categorical_sample["Id"] == categorical_date["Id"]),"left")
  final = final.drop(categorical_date.Id)

  # Split the feature column into new columns 'line', 'station', and 'feature'
  final = final.withColumn("Line", lit(line))
  final = final.withColumn("Station", lit(station))
  final = final.withColumn("Feature_Name", lit(feature))
  final = final.withColumn("Feature_Type", lit("Nominal"))
  final = final.withColumn("Feature_Date", lit(date_column))
  final = final.withColumnRenamed(column, "Feature_Value")
  final = final.withColumnRenamed(date_column, "Measurement_Date")
  
  # Rearange columns
  final = final.select("Id", "Line", "Station", "Response", "Feature_Name", "Feature_Type", "Feature_Value", "Feature_Date", "Measurement_Date")

  return final

# COMMAND ----------

columns = categorical.columns
for i in range(2001, len(columns)):
  final = transform_column(columns[i])
  if final is not None: break

# COMMAND ----------

i

# COMMAND ----------

for column in columns[2003:]:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df is not None: final = final.union(df)

# COMMAND ----------

final.count()

# COMMAND ----------

final.write.format("delta").mode("append").saveAsTable("bosch.part_measurements_categorical")

# COMMAND ----------

categorical = spark.read.table("bosch.part_measurements_categorical")

# COMMAND ----------

categorical.count()

# COMMAND ----------

categorical.show(10)

# COMMAND ----------

categorical.filter("Feature_Date == 'L3_S30_D3539'").show(10)

# COMMAND ----------

categorical.select('Feature_Value').distinct().show()

# COMMAND ----------

categorical.filter("Feature_Value != 'T1'").show(10)

# COMMAND ----------

# WHEN DATE IS NULL
from pyspark.sql.functions import col
from pyspark.sql.functions import col, split, concat, lit, substring, when

def transform_column(column):

  line = column.split("_")[0]
  station = column.split("_")[1]
  feature = column.split("_")[2]
  feature_number = column.split("_")[2][1:]
  date_number = int(feature_number) + 1
  date_column = line + '_' + station + '_' + 'D' + str(date_number)

  categorical_sample = categorical.select("Id", column, "Response")
  categorical_sample = categorical_sample.filter(categorical_sample[column].isNotNull())

  try:
    categorical_date = date.select("Id", date_column)
    return None
  except: # Do not include rows where date measurements are null
    categorical_date = date.select("Id")
    categorical_date = categorical_date.withColumn(date_column, lit(None))
  # except:
  #   return 1
  
  final = categorical_sample.join(categorical_date, (categorical_sample["Id"] == categorical_date["Id"]),"left")
  final = final.drop(categorical_date.Id)

  # Split the feature column into new columns 'line', 'station', and 'feature'
  final = final.withColumn("Line", lit(line))
  final = final.withColumn("Station", lit(station))
  final = final.withColumn("Feature_Name", lit(feature))
  final = final.withColumn("Feature_Type", lit("Nominal"))
  final = final.withColumn("Feature_Date", lit(date_column))
  final = final.withColumnRenamed(column, "Feature_Value")
  final = final.withColumnRenamed(date_column, "Measurement_Date")
  
  # Rearange columns
  final = final.select("Id", "Line", "Station", "Response", "Feature_Name", "Feature_Type", "Feature_Value", "Feature_Date", "Measurement_Date")

  return final

# COMMAND ----------

columns = categorical.columns
count = 0
for column in columns:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df == 1 : count = count + 1

# COMMAND ----------

count

# COMMAND ----------

columns = categorical.columns
for i in range(1401, len(columns)):
  final = transform_column(columns[i])
  if final is not None: break

# COMMAND ----------

i

# COMMAND ----------

for column in columns[1403:1601]:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df is not None: final = final.union(df)

# COMMAND ----------

final.count()

# COMMAND ----------

final.write.format("delta").mode("append").saveAsTable("bosch.part_measurements_categorical")

# COMMAND ----------

test = spark.read.table("bosch.part_measurements_categorical")
test.count()