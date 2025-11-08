# Databricks notebook source
# COMMAND ----------
# Train ALS trên silver_ratings và ghi top-N recommendations
import mlflow
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql.functions import col, explode

SCHEMA = "movies"  # nếu dùng UC: "main.movies"

ratings = spark.table(f"{SCHEMA}.silver_ratings")
movies  = spark.table(f"{SCHEMA}.silver_movies")

(train, test) = ratings.randomSplit([0.8, 0.2], seed=42)

with mlflow.start_run():
    als = ALS(
        rank=50, maxIter=10, regParam=0.1,
        userCol="userId", itemCol="movieId", ratingCol="rating",
        coldStartStrategy="drop", nonnegative=True
    )
    model = als.fit(train)
    preds = model.transform(test)
    rmse = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction").evaluate(preds)
    mlflow.log_metric("rmse", rmse)
    print("RMSE:", rmse)

    mlflow.spark.log_model(model, "model")
    model_uri = mlflow.get_artifact_uri("model")
    reg = mlflow.register_model(model_uri, "MoviesALS")
    print("Registered:", reg.name, "v", reg.version)

    users_df = ratings.select("userId").distinct()
    recs = model.recommendForUserSubset(users_df, 10)
    recs_flat = (recs
                 .select("userId", explode("recommendations").alias("rec"))
                 .select("userId", col("rec.movieId").alias("movieId"), col("rec.rating").alias("score"))
                 .join(movies, on="movieId", how="left"))
    (recs_flat.write
        .format("delta").mode("overwrite")
        .saveAsTable(f"{SCHEMA}.gold_recommendations_top10"))

display(spark.table(f"{SCHEMA}.gold_recommendations_top10").orderBy(col("score").desc()).limit(20))
