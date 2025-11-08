# Databricks Movie Recsys (DLT + ALS)

## 1) Yêu cầu
- Databricks workspace (Community hoặc trả phí)
- Quyền chạy Jobs/Workflows/Delta Live Tables
- (Tuỳ chọn) Unity Catalog; nếu không có, dùng `hive_metastore.movies`

## 2) Cách chạy nhanh
1. Clone repo vào Databricks: Repos → Add → GitHub → chọn repo này
2. (Nếu chưa có) Tạo DB/schema:
   - Không UC: `CREATE DATABASE IF NOT EXISTS movies;`
   - Có UC: `CREATE CATALOG IF NOT EXISTS main; CREATE SCHEMA IF NOT EXISTS main.movies;`
3. Chạy notebook `notebooks/00_load_movielens.py` để tải dữ liệu MovieLens nhỏ vào DBFS:
   - Files: `dbfs:/FileStore/movielens/movies.csv`, `ratings.csv`
4. Tạo Delta Live Tables Pipeline:
   - Workflows → Delta Live Tables → Create
   - Target: `movies` (hoặc `main.movies` nếu có UC)
   - Storage: `dbfs:/pipelines/movies`
   - Library: Notebook → `dlt/01_dlt_movielens.py`
   - Start pipeline
5. Sau khi chạy xong sẽ có các bảng:
   - bronze: `movies.bronze_movies_raw`, `movies.bronze_ratings_raw`
   - silver:  `movies.silver_movies`, `movies.silver_ratings`
   - gold:    `movies.gold_movies_dim`, `movies.gold_ratings_fact`
6. Mở `notebooks/10_train_als.py` → Run:
   - Train ALS, log MLflow, register model `MoviesALS`
   - Ghi `movies.gold_recommendations_top10` (top 10 gợi ý cho mỗi user)

## 3) (Tuỳ chọn) Workflow Job
- Task 1: Run DLT Pipeline
- Task 2: Run notebook `10_train_als.py` (depends on Task 1)
- Email notification on failure

## 4) Model Serving (tuỳ chọn)
- Promote `MoviesALS` → Production → Enable Serving → dùng REST endpoint để suy luận online.

