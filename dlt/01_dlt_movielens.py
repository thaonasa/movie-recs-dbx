# Databricks notebook source
# COMMAND ----------
# Delta Live Tables pipeline cho MovieLens
import dlt
from pyspark.sql.functions import col, regexp_extract, regexp_replace

CATALOG = spark.conf.get("movies.catalog", "")  # ví dụ 'main' nếu dùng UC
TARGET  = spark.conf.get("movies.target", "movies")
MOVIES_PATH  = spark.conf.get("movies.movies_path",  "dbfs:/FileStore/movielens/movies.csv")
RATINGS_PATH = spark.conf.get("movies.ratings_path", "dbfs:/FileStore/movielens/ratings.csv")

@dlt.table(name="bronze_movies_raw", comment="Raw movies CSV (MovieLens)")
def bronze_movies_raw():
    return spark.read.format("csv").option("header", "true").load(MOVIES_PATH)

@dlt.table(name="bronze_ratings_raw", comment="Raw ratings CSV (MovieLens)")
def bronze_ratings_raw():
    return spark.read.format("csv").option("header", "true").load(RATINGS_PATH)

@dlt.table(name="silver_movies", comment="Cleaned movies with parsed year and normalized genres")
def silver_movies():
    df = dlt.read("bronze_movies_raw")
    df = df.withColumn("release_year", regexp_extract(col("title"), r"\((\d{4})\)$", 1).cast("int"))
    df = df.withColumn("title", regexp_replace(col("title"), r"\s*\(\d{4}\)$", ""))
    df = df.withColumn("genres", regexp_replace(col("genres"), r",\s*", "|"))
    return (df.withColumn("movieId", col("movieId").cast("int"))
            .select("movieId", "title", "genres", "release_year"))

@dlt.expect_all({
    "rating_range": "rating >= 0 AND rating <= 5",
    "has_user": "userId IS NOT NULL",
    "has_movie": "movieId IS NOT NULL"
})
@dlt.table(name="silver_ratings", comment="Ratings casted to proper types and validated")
def silver_ratings():
    df = dlt.read("bronze_ratings_raw")
    return (df
            .withColumn("userId", col("userId").cast("int"))
            .withColumn("movieId", col("movieId").cast("int"))
            .withColumn("rating", col("rating").cast("double"))
            .withColumn("timestamp", col("timestamp").cast("long"))
            .select("userId", "movieId", "rating", "timestamp"))

@dlt.table(name="gold_movies_dim", comment="Movies dimension table")
def gold_movies_dim():
    return dlt.read("silver_movies")

@dlt.table(name="gold_ratings_fact", comment="User-movie ratings fact table")
def gold_ratings_fact():
    return dlt.read("silver_ratings")
