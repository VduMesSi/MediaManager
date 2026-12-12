FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# 系统组件层
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Python 依赖层：requirements 不变时复用缓存
COPY requirements.txt .

ARG HTTP_PROXY
ARG HTTPS_PROXY

RUN pip install --no-cache-dir --retries 10 --timeout 120 -r requirements.txt

# 应用代码层：代码修改只影响这一层
COPY app ./app

EXPOSE 8080

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
