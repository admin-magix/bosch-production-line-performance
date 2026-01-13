# Databricks notebook source
numeric = spark.read.table("bosch.delta_numeric")
date = spark.read.table("bosch.delta_date")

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

  numeric_sample = numeric.select("Id", column, "Response")
  numeric_sample = numeric_sample.filter(numeric_sample[column].isNotNull())

  try:
    numeric_date = date.select("Id", date_column)
  # except: # Do not include rows where date measurements are null
  #   numeric_date = date.select("Id")
  #   numeric_date = numeric_date.withColumn(date_column, lit(None))
  except:
    return None
  
  final = numeric_sample.join(numeric_date, (numeric_sample["Id"] == numeric_date["Id"]),"left")
  final = final.drop(numeric_date.Id)

  # Split the feature column into new columns 'line', 'station', and 'feature'
  final = final.withColumn("Line", lit(line))
  final = final.withColumn("Station", lit(station))
  final = final.withColumn("Feature_Name", lit(feature))
  final = final.withColumn("Feature_Type", lit("Numeric"))
  final = final.withColumn("Feature_Date", lit(date_column))
  final = final.withColumnRenamed(column, "Feature_Value")
  final = final.withColumnRenamed(date_column, "Measurement_Date")
  
  # Rearange columns
  final = final.select("Id", "Line", "Station", "Response", "Feature_Name", "Feature_Type", "Feature_Value", "Feature_Date", "Measurement_Date")

  return final

# COMMAND ----------

columns = numeric.columns
for i in range(801, len(columns)):
  final = transform_column(columns[i])
  if final is not None: break

# COMMAND ----------

i

# COMMAND ----------

for column in columns[851:]:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df is not None: final = final.union(df)

# COMMAND ----------

final.count()

# COMMAND ----------

final.write.format("delta").mode("append").saveAsTable("bosch.part_measurements")

# COMMAND ----------

# Check for duplicates

# COMMAND ----------

part_measurements = spark.read.table("bosch.part_measurements")

# COMMAND ----------

part_measurements.count()

# COMMAND ----------



# COMMAND ----------

part_measurements.filter("Response == 1").limit(100).show()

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

  numeric_sample = numeric.select("Id", column, "Response")
  numeric_sample = numeric_sample.filter(numeric_sample[column].isNotNull())

  try:
    numeric_date = date.select("Id", date_column)
    return None
  except: # Do not include rows where date measurements are null
    numeric_date = date.select("Id")
    numeric_date = numeric_date.withColumn(date_column, lit(None))
    # return 1
  # except:
  #   return None
  
  final = numeric_sample.join(numeric_date, (numeric_sample["Id"] == numeric_date["Id"]),"left")
  final = final.drop(numeric_date.Id)

  # Split the feature column into new columns 'line', 'station', and 'feature'
  final = final.withColumn("Line", lit(line))
  final = final.withColumn("Station", lit(station))
  final = final.withColumn("Feature_Name", lit(feature))
  final = final.withColumn("Feature_Type", lit("Numeric"))
  final = final.withColumn("Feature_Date", lit(date_column))
  final = final.withColumnRenamed(column, "Feature_Value")
  final = final.withColumnRenamed(date_column, "Measurement_Date")
  
  # Rearange columns
  final = final.select("Id", "Line", "Station", "Response", "Feature_Name", "Feature_Type", "Feature_Value", "Feature_Date", "Measurement_Date")

  return final

# COMMAND ----------

columns = numeric.columns
count = 0
for column in columns:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df == 1 : 
    count = count + 1
    print(count)

# COMMAND ----------

count

# COMMAND ----------

columns = numeric.columns
for i in range(601, len(columns)):
  final = transform_column(columns[i])
  if final is not None: break

# COMMAND ----------

i

# COMMAND ----------

for column in columns[613:]:
  if column == 'Id' or column == 'Response': continue

  df = transform_column(column)
  if df is not None: final = final.union(df)

# COMMAND ----------

final = final.dropDuplicates()

# COMMAND ----------

final.count()

# COMMAND ----------



# COMMAND ----------

final.write.format("delta").mode("overwrite").saveAsTable("bosch.part_measurements_null")