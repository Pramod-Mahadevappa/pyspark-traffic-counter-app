FROM python:3.10-slim
ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH="/app"
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk build-essential curl \
    && rm -rf /var/lib/apt/lists/*
COPY app/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN chmod +x /app/docker/entrypoint.sh
ENTRYPOINT ["/app/docker/entrypoint.sh"]