# Chạy data/generate.py (mount chỉ đọc) để nạp dữ liệu mẫu vào Postgres.
FROM python:3.12-slim
RUN pip install --no-cache-dir "psycopg[binary]==3.2.*"
WORKDIR /app
