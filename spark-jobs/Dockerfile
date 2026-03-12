# spark-jobs/Dockerfile
# Spark 3.5.1 + Iceberg 1.4.3 + PostgreSQL JDBC + AWS S3A (for MinIO)
#
# JARs are downloaded at build time — requires internet on the build machine.
# kind load docker-image handles the transfer into the cluster.
#
# Iceberg version matrix:
#   Spark 3.5.x → iceberg-spark-runtime-3.5_2.12
#   Iceberg 1.4.x → works with Flink's iceberg-flink-runtime-1.18 (same catalog)
#
# Why these specific versions:
#   hadoop-aws 3.3.4   — matches Spark 3.5.1's bundled Hadoop
#   aws-java-sdk-bundle 1.12.262 — minimum for S3FileIO + path-style MinIO access
#   postgresql 42.7.1  — latest stable JDBC 4.2 driver

FROM apache/spark:3.5.1-python3

USER root

# Install Python deps for the job script
RUN pip install --no-cache-dir pyspark==3.5.1

# Download all required JARs into Spark's jars directory
# They are auto-loaded by spark-submit without --jars flags
RUN set -e && \
    BASE=/opt/spark/jars && \
    \
    echo "→ Iceberg Spark runtime" && \
    curl -fsSL -o ${BASE}/iceberg-spark-runtime-3.5_2.12-1.4.3.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.3/iceberg-spark-runtime-3.5_2.12-1.4.3.jar && \
    \
    echo "→ Iceberg AWS module (S3FileIO)" && \
    curl -fsSL -o ${BASE}/iceberg-aws-bundle-1.4.3.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.4.3/iceberg-aws-bundle-1.4.3.jar && \
    \
    echo "→ PostgreSQL JDBC" && \
    curl -fsSL -o ${BASE}/postgresql-42.7.1.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar && \
    \
    echo "→ Hadoop AWS (S3A filesystem)" && \
    curl -fsSL -o ${BASE}/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    \
    echo "→ AWS SDK bundle" && \
    curl -fsSL -o ${BASE}/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    \
    echo "All JARs downloaded."

# Copy the backfill job
COPY backfill.py /app/backfill.py

USER spark

ENTRYPOINT ["/opt/spark/bin/spark-submit", \
            "--master", "local[2]", \
            "/app/backfill.py"]