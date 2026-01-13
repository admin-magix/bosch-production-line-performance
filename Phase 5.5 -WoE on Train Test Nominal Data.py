# Databricks notebook source
# Function for split train/test on exclusive id
import pyspark.sql.functions as F

def split(dataset, category, test_fraction):
  train_test_split = (dataset.select(category).distinct()  # removing duplicate categories
                        .withColumn("rand_val", F.rand())
                        .withColumn("data_type", F.when(F.col("rand_val") < test_fraction, "test").otherwise("train")))
  # inner join removes all rows other than train
  train_df = (train_test_split.filter(F.col("data_type") == "train").join(dataset, on=category)).drop("rand_val", "data_type")  
  test_df = (train_test_split.filter(F.col("data_type") == "test").join(dataset, on=category)).drop("rand_val", "data_type")

  return train_df, test_df

# COMMAND ----------

df = spark.read.table("bosch.part_measurements_categorical")
path = spark.read.table("bosch.path_woe").select("Id", "Path")
df = df.join(path, "Id")
df = df.filter(df.Feature_Value.isNotNull() & df.Response.isNotNull()) # Do not include null values
train, test = split(df, "Id", 0.2)

# COMMAND ----------

# Check splitting
print(df.count())
print(train.count())
print(test.count())

# Check Id splitting
print(df.select("Id").distinct().count())
print(train.select("Id").distinct().count())
print(test.select("Id").distinct().count())

# Check common ids (should be empty)
train.select("Id").distinct().join(test.select("Id").distinct(), "Id").show()

# Check how many faults are indlucded
print(df.filter(F.col("Response") == 1).select("Id").distinct().count())
print(train.filter(F.col("Response") == 1).select("Id").distinct().count())
print(test.filter(F.col("Response") == 1).select("Id").distinct().count())

# COMMAND ----------

# MAGIC %md #WoE

# COMMAND ----------

# MAGIC %run ./woe_class

# COMMAND ----------

cols_to_woe = ["Line", "Station", "Feature_Value", "Path"]
woe = WOE_IV(train, cols_to_woe, 'Response', 0)

# woe encoding
woe.fit()


# COMMAND ----------

basePath = "/tmp"
woe.save(basePath + "/woe")

# COMMAND ----------

# Predict testing data
df = spark.read.table("bosch.part_measurements_categorical")
path = spark.read.table("bosch.path_woe_test").select("Id", "Path")
test = df.join(path, "Id")
test = test.filter(test.Feature_Value.isNotNull())
test = test.filter(test.Response.isNull())
encoded_test_df = woe.transform(test)

test_dataset = encoded_test_df.groupBy("Id").agg(F.min("Station_woe").alias("MinWoEStation"),
    F.max("Station_woe").alias("MaxWoEStation"),
    F.mean("Station_woe").alias("MeanWoEStation"),
    F.stddev("Station_woe").alias("StdDevWoEStation"), 
    F.min("Line_woe").alias("MinWoELine"),
    F.max("Line_woe").alias("MaxWoELine"),
    F.mean("Line_woe").alias("MeanWoELine"),
    F.stddev("Line_woe").alias("StdDevWoELine"), 
    F.min("Feature_Value_woe").alias("MinWoEFeatureValue"),
    F.max("Feature_Value_woe").alias("MaxWoEFeatureValue"),
    F.mean("Feature_Value_woe").alias("MeanWoEFeatureValue"),
    F.stddev("Feature_Value_woe").alias("StdDevWoEFeatureValue"),
    F.min("Path_woe").alias("MinWoEPath"),
    F.max("Path_woe").alias("MaxWoEPath"),
    F.mean("Path_woe").alias("MeanWoEPath"),
    F.stddev("Path_woe").alias("StdDevWoEPath")
 )

test_dataset.write.format("delta").mode("overwrite").saveAsTable(f"bosch.categorical_extended_test_2_dataset")

# COMMAND ----------

encoded_train_df = woe.transform(train)
encoded_test_df = woe.transform(test)

# COMMAND ----------

# path_woe_df = spark.read.table("bosch.path_woe")
# encoded_train_df = encoded_train_df.join(path_woe_df, "Id").withColumnRenamed("WoE", "Path_woe")
# encoded_test_df = encoded_test_df.join(path_woe_df, "Id").withColumnRenamed("WoE", "Path_woe")

# COMMAND ----------

train_dataset = encoded_train_df.groupBy("Id").agg(F.min("Station_woe").alias("MinWoEStation"),
    F.max("Station_woe").alias("MaxWoEStation"),
    F.mean("Station_woe").alias("MeanWoEStation"),
    F.stddev("Station_woe").alias("StdDevWoEStation"), 
    F.min("Line_woe").alias("MinWoELine"),
    F.max("Line_woe").alias("MaxWoELine"),
    F.mean("Line_woe").alias("MeanWoELine"),
    F.stddev("Line_woe").alias("StdDevWoELine"), 
    F.min("Feature_Value_woe").alias("MinWoEFeatureValue"),
    F.max("Feature_Value_woe").alias("MaxWoEFeatureValue"),
    F.mean("Feature_Value_woe").alias("MeanWoEFeatureValue"),
    F.stddev("Feature_Value_woe").alias("StdDevWoEFeatureValue"),
    F.min("Path_woe").alias("MinWoEPath"),
    F.max("Path_woe").alias("MaxWoEPath"),
    F.mean("Path_woe").alias("MeanWoEPath"),
    F.stddev("Path_woe").alias("StdDevWoEPath")
 )

test_dataset = encoded_test_df.groupBy("Id").agg(F.min("Station_woe").alias("MinWoEStation"),
    F.max("Station_woe").alias("MaxWoEStation"),
    F.mean("Station_woe").alias("MeanWoEStation"),
    F.stddev("Station_woe").alias("StdDevWoEStation"), 
    F.min("Line_woe").alias("MinWoELine"),
    F.max("Line_woe").alias("MaxWoELine"),
    F.mean("Line_woe").alias("MeanWoELine"),
    F.stddev("Line_woe").alias("StdDevWoELine"), 
    F.min("Feature_Value_woe").alias("MinWoEFeatureValue"),
    F.max("Feature_Value_woe").alias("MaxWoEFeatureValue"),
    F.mean("Feature_Value_woe").alias("MeanWoEFeatureValue"),
    F.stddev("Feature_Value_woe").alias("StdDevWoEFeatureValue"),
    F.min("Path_woe").alias("MinWoEPath"),
    F.max("Path_woe").alias("MaxWoEPath"),
    F.mean("Path_woe").alias("MeanWoEPath"),
    F.stddev("Path_woe").alias("StdDevWoEPath")
 )


# COMMAND ----------

# INCLUDE PERCENTILES
train_dataset = encoded_train_df.groupBy("Id").agg(F.min("Station_woe").alias("MinWoEStation"),
    F.max("Station_woe").alias("MaxWoEStation"),
    F.mean("Station_woe").alias("MeanWoEStation"),
    F.stddev("Station_woe").alias("StdDevWoEStation"), 
    F.expr("percentile_approx(Station_woe, 0.25)").alias("Percentile25WoEStation"),
    F.expr("percentile_approx(Station_woe, 0.5)").alias("MedianWoEStation"),
    F.expr("percentile_approx(Station_woe, 0.75)").alias("Percentile75WoEStation"),
    F.min("Line_woe").alias("MinWoELine"),
    F.max("Line_woe").alias("MaxWoELine"),
    F.mean("Line_woe").alias("MeanWoELine"),
    F.stddev("Line_woe").alias("StdDevWoELine"), 
    F.expr("percentile_approx(Line_woe, 0.25)").alias("Percentile25WoELine"),
    F.expr("percentile_approx(Line_woe, 0.5)").alias("MedianWoELinen"),
    F.expr("percentile_approx(Line_woe, 0.75)").alias("Percentile75WoELine"),
    F.min("Feature_Value_woe").alias("MinWoEFeatureValue"),
    F.max("Feature_Value_woe").alias("MaxWoEFeatureValue"),
    F.mean("Feature_Value_woe").alias("MeanWoEFeatureValue"),
    F.stddev("Feature_Value_woe").alias("StdDevWoEFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.25)").alias("Percentile25WoESFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.5)").alias("MedianWoEFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.75)").alias("Percentile75WoEFeatureValue"),
    F.min("Path_woe").alias("MinWoEPath"),
    F.max("Path_woe").alias("MaxWoEPath"),
    F.mean("Path_woe").alias("MeanWoEPath"),
    F.stddev("Path_woe").alias("StdDevWoEPath"),
    F.expr("percentile_approx(Path_woe, 0.25)").alias("Percentile25WoEPath"),
    F.expr("percentile_approx(Path_woe, 0.5)").alias("MedianWoEPath"),
    F.expr("percentile_approx(Path_woe, 0.75)").alias("Percentile75WoEPath"),
 )

test_dataset = encoded_test_df.groupBy("Id").agg(F.min("Station_woe").alias("MinWoEStation"),
    F.max("Station_woe").alias("MaxWoEStation"),
    F.mean("Station_woe").alias("MeanWoEStation"),
    F.stddev("Station_woe").alias("StdDevWoEStation"), 
    F.expr("percentile_approx(Station_woe, 0.25)").alias("Percentile25WoEStation"),
    F.expr("percentile_approx(Station_woe, 0.5)").alias("MedianWoEStation"),
    F.expr("percentile_approx(Station_woe, 0.75)").alias("Percentile75WoEStation"),
    F.min("Line_woe").alias("MinWoELine"),
    F.max("Line_woe").alias("MaxWoELine"),
    F.mean("Line_woe").alias("MeanWoELine"),
    F.stddev("Line_woe").alias("StdDevWoELine"), 
    F.expr("percentile_approx(Line_woe, 0.25)").alias("Percentile25WoELine"),
    F.expr("percentile_approx(Line_woe, 0.5)").alias("MedianWoELinen"),
    F.expr("percentile_approx(Line_woe, 0.75)").alias("Percentile75WoELine"),
    F.min("Feature_Value_woe").alias("MinWoEFeatureValue"),
    F.max("Feature_Value_woe").alias("MaxWoEFeatureValue"),
    F.mean("Feature_Value_woe").alias("MeanWoEFeatureValue"),
    F.stddev("Feature_Value_woe").alias("StdDevWoEFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.25)").alias("Percentile25WoESFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.5)").alias("MedianWoEFeatureValue"),
    F.expr("percentile_approx(Feature_Value_woe, 0.75)").alias("Percentile75WoEFeatureValue"),
    F.min("Path_woe").alias("MinWoEPath"),
    F.max("Path_woe").alias("MaxWoEPath"),
    F.mean("Path_woe").alias("MeanWoEPath"),
    F.stddev("Path_woe").alias("StdDevWoEPath"),
    F.expr("percentile_approx(Path_woe, 0.25)").alias("Percentile25WoEPath"),
    F.expr("percentile_approx(Path_woe, 0.5)").alias("MedianWoEPath"),
    F.expr("percentile_approx(Path_woe, 0.75)").alias("Percentile75WoEPath"),
 )


# COMMAND ----------

display(test_dataset.where(F.col("MeanWoELine").isNull()))

# COMMAND ----------

from pyspark.sql.functions import min, max

# Calculate the minimum and maximum for each column
for column in train_dataset.columns:
    min_value = train_dataset.select(min(column)).first()[0]
    max_value = train_dataset.select(max(column)).first()[0]
    print(f"Column: {column}, Min: {min_value}, Max: {max_value}")

# COMMAND ----------

train_dataset = train_dataset.fillna(value=0)
test_dataset = test_dataset.fillna(value=0)

# COMMAND ----------

display(test_dataset)

# COMMAND ----------

display(train_dataset)

# COMMAND ----------

# train_dataset.write.format("delta").mode("overwrite").saveAsTable(f"bosch.categorical_train_dataset")
# test_dataset.write.format("delta").mode("overwrite").saveAsTable(f"bosch.categorical_test_dataset")

train_dataset.write.format("delta").mode("overwrite").saveAsTable(f"bosch.categorical_extended_train_2_dataset")
test_dataset.write.format("delta").mode("overwrite").saveAsTable(f"bosch.categorical_extended_test_2_dataset")

# COMMAND ----------

