# Use a slim Python image
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Cài các package hệ thống cần thiết (nếu cần build psycopg2, libpq-dev...)
RUN apt-get update \
	&& apt-get install -y --no-install-recommends \
	build-essential \
	libpq-dev \
	&& rm -rf /var/lib/apt/lists/*

# Copy chỉ requirements trước để tận dụng cache layer
COPY requirements.txt .

RUN pip install --upgrade pip
RUN pip install --no-cache-dir -r requirements.txt

# Copy toàn bộ source
COPY . .

# Mặc định chạy module dạng package
# (docker-compose có thể override command)
CMD ["python", "-m", "engine.local_worker"]
