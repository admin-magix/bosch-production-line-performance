# Databricks notebook source
pip install mlflow

# COMMAND ----------

pip install xgboost

# COMMAND ----------

# Import libraries
from pyspark.sql.functions import mean, when, rand, col, min, max, explode, array, lit
import pyspark.sql.functions as F
import math
import random
from pyspark.sql import Row
from sklearn import neighbors
from pyspark.ml.feature import VectorAssembler
import numpy as np

# COMMAND ----------

def prepare_dataset(dataset):

  # Fill nulls with mean based on each column, if mean is null, fill with 0
  mean_values = dataset.select(*(mean(col(column)).alias(column) for column in dataset.columns[:-1])).first().asDict()
  dataset = dataset.na.fill(mean_values, subset=[column for column in dataset.columns[:-1]])
  dataset = dataset.fillna(0)

  # Normalization
  scaledData = dataset

  # Specify the columns to normalize
  columns_to_normalize = dataset.columns[0:-1]

  # Calculate min and max values for each column
  min_max_values = dataset.select([min(col(c)).alias(f"min_{c}") for c in columns_to_normalize] +
                                  [max(col(c)).alias(f"max_{c}") for c in columns_to_normalize]).collect()[0]

  # Normalize each column
  for c in columns_to_normalize:
      min_col = min_max_values[f"min_{c}"]
      max_col = min_max_values[f"max_{c}"]
      scaledData = scaledData.withColumn(c, (col(c) - min_col) / (max_col - min_col))
  dataset = scaledData

  # Iterate through columns and cast to float
  for col_name in dataset.columns:
      dataset = dataset.withColumn(col_name, col(col_name).cast("double"))

  return dataset

# Handle unbalanced data
def vectorizerFunction(dataInput, TargetFieldName):
    if(dataInput.select(TargetFieldName).distinct().count() != 2):
        raise ValueError("Target field must have only 2 distinct classes")
    dataInput = dataInput.fillna(0)
    columnNames = list(dataInput.columns)
    columnNames.remove(TargetFieldName)
    dataInput = dataInput.select((','.join(columnNames)+','+TargetFieldName).split(','))
    assembler=VectorAssembler(inputCols = columnNames, outputCol = 'features', handleInvalid = "skip")
    pos_vectorized = assembler.transform(dataInput)
    vectorized = pos_vectorized.select('features',TargetFieldName).withColumn('label',pos_vectorized[TargetFieldName]).drop(TargetFieldName)
    return vectorized

def SmoteSampling(vectorized, k = 5, minorityClass = 1, majorityClass = 0, percentageOver = 200, percentageUnder = 100):
    if(percentageUnder > 100|percentageUnder < 10):
        raise ValueError("Percentage Under must be in range 10 - 100");
    if(percentageOver < 100):
        raise ValueError("Percentage Over must be in at least 100");
    dataInput_min = vectorized[vectorized['label'] == minorityClass]
    dataInput_maj = vectorized[vectorized['label'] == majorityClass]
    feature = dataInput_min.select('features')
    feature = feature.rdd
    feature = feature.map(lambda x: x[0])
    feature = feature.collect()
    feature = np.asarray(feature)
    # feature = feature.reshape(-1, 1)
    nbrs = neighbors.NearestNeighbors(n_neighbors=k, algorithm='auto').fit(feature)
    neighbours =  nbrs.kneighbors(feature)
    gap = neighbours[0]
    neighbours = neighbours[1]
    min_rdd = dataInput_min.drop('label').rdd
    pos_rddArray = min_rdd.map(lambda x : list(x))
    pos_ListArray = pos_rddArray.collect()
    min_Array = list(pos_ListArray)
    newRows = []
    nt = len(min_Array)
    nexs = percentageOver/100
    for i in range(int(nt)):
        for j in range(int(nexs)):
            neigh = random.randint(1,k)
            difs = min_Array[neigh][0] - min_Array[i][0]
            newRec = (min_Array[i][0]+random.random()*difs)
            newRows.insert(0,(newRec))
    newData_rdd = sc.parallelize(newRows)
    newData_rdd_new = newData_rdd.map(lambda x: Row(features = x, label = 1))
    new_data = newData_rdd_new.toDF()
    new_data_minor = dataInput_min.unionAll(new_data)
    new_data_major = dataInput_maj.sample(False, (float(percentageUnder)/float(100)))
    return new_data_major.unionAll(new_data_minor)

# COMMAND ----------

# Import datasets
train_data = spark.read.table("bosch.categorical_extended_train_dataset")
test_data = spark.read.table("bosch.categorical_extended_test_dataset")

# Add the response for each part
response = spark.read.table("bosch.delta_numeric").select("Id", "Response")
train_data = train_data.join(response, "Id")
test_data = test_data.join(response, "Id")
train_data = train_data.drop("Id")
test_data = test_data.drop("Id")

# Drop percentiles
# List of columns to drop
# columns_to_drop = [col for col in train_data.columns if "Median" in col or "Percentile" in col]
# train_data = train_data.drop(*columns_to_drop)
# test_data = test_data.drop(*columns_to_drop)

# Add all faults in the training
# train_data = train_data.unionAll(test_data.filter(F.col("Response") == 1))

# Prepare datasets
train_data = prepare_dataset(train_data)
test_data = prepare_dataset(test_data)

# Balance train
vector = vectorizerFunction(train_data, 'Response')
train_data = SmoteSampling(vector, k = 2, minorityClass = 1, majorityClass = 0, percentageOver = 10000, percentageUnder = 100)
train_data = train_data.withColumnRenamed("label","Response")

train_data = train_data.fillna(0)
test_data = test_data.fillna(0)

# COMMAND ----------

train_data.filter(F.col("label") == 1).count()

# COMMAND ----------

train_data.count()

# COMMAND ----------

def log_metrics(modelName, train_predictions, test_predictions):
  binary_evaluator = BinaryClassificationEvaluator(labelCol="Response")
  multiclass_evaluator = MulticlassClassificationEvaluator(labelCol="Response", metricName="accuracy")
  # Define a dictionary of metrics for training data
  train_metrics = {
      str(modelName + " Train AUC"): binary_evaluator.evaluate(train_predictions, {binary_evaluator.metricName: "areaUnderROC"}),
      str(modelName + " Train Accuracy"): multiclass_evaluator.evaluate(train_predictions, {multiclass_evaluator.metricName: "accuracy"}),
      str(modelName + " Train Precision"): multiclass_evaluator.evaluate(train_predictions, {multiclass_evaluator.metricName: "precisionByLabel"}),
      str(modelName + " Train Recall"): multiclass_evaluator.evaluate(train_predictions, {multiclass_evaluator.metricName: "recallByLabel"}),
      str(modelName + " Train F1"): multiclass_evaluator.evaluate(train_predictions, {multiclass_evaluator.metricName: "f1"})
  }

  # Define a dictionary of metrics for test data
  test_metrics = {
      str(modelName + " Test AUC"): binary_evaluator.evaluate(test_predictions, {binary_evaluator.metricName: "areaUnderROC"}),
      str(modelName + " Test Accuracy"): multiclass_evaluator.evaluate(test_predictions, {multiclass_evaluator.metricName: "accuracy"}),
      str(modelName + " Test Precision"): multiclass_evaluator.evaluate(test_predictions, {multiclass_evaluator.metricName: "precisionByLabel"}),
      str(modelName + " Test Recall"): multiclass_evaluator.evaluate(test_predictions, {multiclass_evaluator.metricName: "recallByLabel"}),
      str(modelName + " Test F1"): multiclass_evaluator.evaluate(test_predictions, {multiclass_evaluator.metricName: "f1"})
  }
  return train_metrics, test_metrics

# COMMAND ----------

# MAGIC %md
# MAGIC #### MLlib Classification

# COMMAND ----------

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier, DecisionTreeClassifier, FMClassifier,MultilayerPerceptronClassifier, LinearSVC
from xgboost.spark import SparkXGBClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml import Pipeline
import mlflow
import time

# Split the data into training and testing sets
# (train_data, test_data) = features.randomSplit([0.8, 0.2], seed=123)

# Define the input features column names
input_features = test_data.columns[:-1]

# Create a VectorAssembler to assemble the input features into a single vector column
assembler = VectorAssembler(inputCols=input_features, outputCol="features")
assembler.setHandleInvalid("skip")

# Define the ML models
random_forest = RandomForestClassifier(labelCol="Response", featuresCol="features", maxDepth=10, featureSubsetStrategy='sqrt',numTrees=150)
gbt = GBTClassifier(labelCol="Response", featuresCol="features",maxDepth=5,maxBins=128,stepSize=0.3)
decision_tree = DecisionTreeClassifier(labelCol="Response", featuresCol="features",maxDepth=10,maxBins=64)
xgb = SparkXGBClassifier(label_col="Response",features_col="features", max_depth=15,num_round=100,num_workers=2,learning_rate=0.3)
fm = FMClassifier(labelCol="Response", featuresCol="features",factorSize=8,maxIter=50,stepSize=0.1,regParam=0.0)
layers = [len(input_features), 64, 32, 2] 
layers = [28, 64, 32, 2] 
mpc = MultilayerPerceptronClassifier(labelCol="Response", featuresCol="features",layers=layers)
svc = LinearSVC(labelCol="Response", featuresCol="features")

# Create a pipeline for each model
random_forest_pipeline = Pipeline(stages=[random_forest])
gbt_pipeline = Pipeline(stages=[gbt])
decision_tree_pipeline = Pipeline(stages=[decision_tree])
xgb_pipeline = Pipeline(stages=[xgb])
fm_pipeline = Pipeline(stages=[fm])
mpc_pipeline = Pipeline(stages=[mpc])
svc_pipeline = Pipeline(stages=[svc])

pipelines = [xgb_pipeline, random_forest_pipeline, decision_tree_pipeline, gbt_pipeline, fm_pipeline, svc_pipeline, mpc_pipeline]
modelNames = ["XGBoost", "Random Forest", "Decision Tree", "Gradient Boosting Machine", "Factorization Machines", "Linear Support Vector", "Multilayer Perceptron"]

# Train the models
with mlflow.start_run():

    for pipeline, modelName in zip(pipelines, modelNames): 
      start_time = time.time()
      _model = pipeline.fit(train_data)
      test_predictions = _model.transform(assembler.transform(test_data))
      train_predictions = _model.transform(train_data)
      execution_time = time.time() - start_time
      # Log the metrics using MLflow
      train_metrics, test_metrics = log_metrics(modelName, train_predictions, test_predictions)
      mlflow.log_metrics(train_metrics)
      mlflow.log_metrics(test_metrics)
      mlflow.log_param(str(modelName + " Execution Time"), execution_time)


# COMMAND ----------

test_predictions

# COMMAND ----------

# Collect the rows into a list
rows = test_predictions.limit(10).collect()
for row in rows:
    print("Probability is " + str(row.probability) + ", Label is " + str(row.prediction))