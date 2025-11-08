# Databricks notebook source
# COMMAND ----------
# Tải dataset MovieLens "ml-latest-small" vào DBFS để DLT đọc

import os, io, zipfile, requests, shutil

target_dir = "/dbfs/FileStore/movielens"
os.makedirs(target_dir, exist_ok=True)

url = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
print("Downloading MovieLens (ml-latest-small)...")
content = requests.get(url, timeout=60).content

with zipfile.ZipFile(io.BytesIO(content)) as z:
    z.extractall(target_dir)

src_dir = f"{target_dir}/ml-latest-small"
ratings_src = f"{src_dir}/ratings.csv"
movies_src = f"{src_dir}/movies.csv"
ratings_dst = f"{target_dir}/ratings.csv"
movies_dst = f"{target_dir}/movies.csv"

shutil.copyfile(ratings_src, ratings_dst)
shutil.copyfile(movies_src, movies_dst)

print("Files written to DBFS:")
display(dbutils.fs.ls("dbfs:/FileStore/movielens/"))

# Preview
ratings = spark.read.option("header", True).csv("dbfs:/FileStore/movielens/ratings.csv")
movies  = spark.read.option("header", True).csv("dbfs:/FileStore/movielens/movies.csv")
display(ratings.limit(5))
display(movies.limit(5))
