FROM python:3.11-slim
WORKDIR /app
RUN apt-get update -qq && \
    apt-get install -y --no-install-recommends libpq-dev && \
    rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY generator.py .
CMD ["python", "generator.py", "--tps", "5"]
