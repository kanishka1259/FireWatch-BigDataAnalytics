FROM python:3.11-slim

# Install OpenJDK 17 (required by PySpark 4.x) and procps
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PYTHONUNBUFFERED=1
ENV PORT=7860
ENV ENABLE_SPARK=true

# Create non-root user (UID 1000, required by Hugging Face Spaces)
RUN useradd -m -u 1000 user
WORKDIR /app

# Install Python dependencies first for better layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy project files and set ownership for SQLite/Spark temp writes
COPY --chown=user:user . .
RUN mkdir -p /app/outputs/data /app/outputs/charts && chown -R user:user /app

USER user

EXPOSE 7860

# Use 1 Gunicorn worker with 4 threads so only one SparkSession JVM is initialized
CMD ["sh", "-c", "gunicorn -w 1 --threads 4 --timeout 180 --bind 0.0.0.0:${PORT} webapp.app:app"]
