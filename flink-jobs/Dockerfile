# ─────────────────────────────────────────────────────────────
# Retail Analytics — PyFlink image
# Aligned with fraud-detection reference Dockerfile which has a
# confirmed-working JAR set for Flink 1.18 + Iceberg + S3/MinIO.
# ─────────────────────────────────────────────────────────────

FROM flink:1.18.1-scala_2.12-java11

LABEL maintainer="retail-analytics-pipeline"
LABEL description="PyFlink retail analytics job — Kafka source, Iceberg + ClickHouse sinks, RocksDB state"

# ── Version pins ───────────────────────────────────────────────────────────────
ARG FLINK_VERSION=1.18.1
# CRITICAL: PYFLINK_VERSION must match the flink base image exactly.
# 1.18.0 vs 1.18.1 causes a py4j gateway protocol mismatch at startup.
ARG PYFLINK_VERSION=1.18.1
ARG KAFKA_CONNECTOR_VERSION=3.1.0-1.18
# flink-connector-kafka 3.1.0 requires kafka-clients 3.4.0.
# The Flink base image does NOT include kafka-clients — must be explicit.
ARG KAFKA_CLIENTS_VERSION=3.4.0
ARG ICEBERG_VERSION=1.5.2
ARG HADOOP_VERSION=3.3.4
ARG HADOOP_SHADED_GUAVA_VERSION=1.1.1
ARG COMMONS_CONFIG_VERSION=2.1.1
ARG COMMONS_LOGGING_VERSION=1.1.3
# commons-beanutils is a transitive dep of commons-configuration2.
# PropertiesConfiguration and BeanHelper call BeanUtils at runtime.
# Without this jar, any config bean access throws ClassNotFoundException.
ARG COMMONS_BEANUTILS_VERSION=1.9.4
# woodstox 5.3.0: pinned by hadoop-common 3.3.4, confirmed working with Flink 1.18.
ARG WOODSTOX_VERSION=5.3.0
ARG STAX2_API_VERSION=4.2.1
ARG AWS_SDK_VERSION=1.12.262

# ── Install Python + build tools, install PyFlink, remove build tools ──────────
#
# gcc/g++/python3-dev are needed ONLY during 'pip install apache-flink'
# (C extension compilation). Removing them in the same RUN layer keeps
# the final image smaller and reduces 'kind load' time.
#
# pip note: flink:1.18.1 is Debian 11 (Bullseye). Bullseye ships pip 20.x
# which does not support --break-system-packages (added in pip 22.x).
# We upgrade to pip<23 which works cleanly on Bullseye without PEP 668 issues.
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 \
        python3-dev \
        python3-pip \
        gcc \
        g++ \
        librdkafka-dev \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && pip3 install --no-cache-dir --upgrade "pip<23" \
    && pip3 install --no-cache-dir \
        apache-flink==${PYFLINK_VERSION} \
        requests==2.31.0 \
    && apt-get purge -y --auto-remove gcc g++ python3-dev librdkafka-dev \
    && rm -rf /var/lib/apt/lists/* /tmp/* /root/.cache

# ── Download all connector JARs in ONE layer ──────────────────────────────────
#
# DEFINITIVE JAR SET for Flink 1.18 + Iceberg 1.5.2 + Hadoop + S3/MinIO
#
# Root cause of all previous ClassNotFoundErrors:
#   FlinkCatalogFactory.clusterHadoopConf() unconditionally calls new HdfsConfiguration()
#   for ALL Iceberg catalog types (including REST). This requires the full
#   Hadoop dependency tree at original (unshaded) package paths.
#
# Failed approaches that led here (documented to avoid re-trying them):
#   hadoop-client-runtime alone       → shades everything under org.apache.hadoop.shaded.*
#                                        so original paths are gone
#   hadoop-client-api + runtime       → hadoop-client-api is a thin interface jar only
#   hadoop-common alone               → missing HdfsConfiguration, woodstox, commons-*
#   hadoop-common + hdfs-client       → missing woodstox XML parser, commons-*, etc.
#   hadoop-common + hdfs-client       → missing UserGroupInformation static init deps
#    + woodstox + stax2-api
#
# CONFIRMED WORKING — full transitive set:
#   hadoop-common              → Configuration, FileSystem, UserGroupInformation
#   hadoop-hdfs-client         → HdfsConfiguration (called by FlinkCatalogFactory)
#   hadoop-mapreduce-client-core → JobConf and MR input format classes used by Iceberg
#   hadoop-auth                → Kerberos/SPNEGO auth (needed by UGI static init)
#   hadoop-shaded-guava        → Hadoop's guava shim (avoids conflict with Flink's guava)
#   commons-configuration2     → ReaderBasedXMLReader used by hadoop Configuration
#   commons-logging            → logging bridge for commons-configuration2
#   commons-beanutils          → PropertiesConfiguration bean access (runtime dep)
#   woodstox-core 5.3.0        → StAX2 XML parser called when Configuration loads XML
#   stax2-api                  → woodstox API layer
WORKDIR /tmp/jars

RUN MAVEN="https://repo1.maven.org/maven2" \
    \
    # ── Kafka ──────────────────────────────────────────────────────────────────
    && curl -fsSL -o /opt/flink/lib/flink-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar \
        "${MAVEN}/org/apache/flink/flink-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar \
        "${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
    \
    # ── Iceberg ────────────────────────────────────────────────────────────────
    && curl -fsSL -o /opt/flink/lib/iceberg-flink-runtime-1.18-${ICEBERG_VERSION}.jar \
        "${MAVEN}/org/apache/iceberg/iceberg-flink-runtime-1.18/${ICEBERG_VERSION}/iceberg-flink-runtime-1.18-${ICEBERG_VERSION}.jar" \
    \
    # iceberg-aws-bundle: provides AWS SDK v2 (software.amazon.awssdk.*)
    # required by S3FileIO. iceberg-flink-runtime deliberately excludes it
    # to avoid bundling 100MB+. Without this, REST catalog fails at initialize()
    # with NoClassDefFoundError: software/amazon/awssdk/services/s3/model/S3Exception
    && curl -fsSL -o /opt/flink/lib/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
        "${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
    \
    # ── Hadoop core (unshaded — classes at original org.apache.hadoop.* paths) ─
    && curl -fsSL -o /opt/flink/lib/hadoop-common-${HADOOP_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/hadoop-common/${HADOOP_VERSION}/hadoop-common-${HADOOP_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/hadoop-hdfs-client-${HADOOP_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/hadoop-hdfs-client/${HADOOP_VERSION}/hadoop-hdfs-client-${HADOOP_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/hadoop-mapreduce-client-core-${HADOOP_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/hadoop-mapreduce-client-core/${HADOOP_VERSION}/hadoop-mapreduce-client-core-${HADOOP_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/hadoop-auth-${HADOOP_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/hadoop-auth/${HADOOP_VERSION}/hadoop-auth-${HADOOP_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/hadoop-shaded-guava-${HADOOP_SHADED_GUAVA_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/thirdparty/hadoop-shaded-guava/${HADOOP_SHADED_GUAVA_VERSION}/hadoop-shaded-guava-${HADOOP_SHADED_GUAVA_VERSION}.jar" \
    \
    # ── Hadoop XML / config parsing transitive deps ────────────────────────────
    && curl -fsSL -o /opt/flink/lib/commons-configuration2-${COMMONS_CONFIG_VERSION}.jar \
        "${MAVEN}/org/apache/commons/commons-configuration2/${COMMONS_CONFIG_VERSION}/commons-configuration2-${COMMONS_CONFIG_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/commons-logging-${COMMONS_LOGGING_VERSION}.jar \
        "${MAVEN}/commons-logging/commons-logging/${COMMONS_LOGGING_VERSION}/commons-logging-${COMMONS_LOGGING_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/commons-beanutils-${COMMONS_BEANUTILS_VERSION}.jar \
        "${MAVEN}/commons-beanutils/commons-beanutils/${COMMONS_BEANUTILS_VERSION}/commons-beanutils-${COMMONS_BEANUTILS_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/woodstox-core-${WOODSTOX_VERSION}.jar \
        "${MAVEN}/com/fasterxml/woodstox/woodstox-core/${WOODSTOX_VERSION}/woodstox-core-${WOODSTOX_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/stax2-api-${STAX2_API_VERSION}.jar \
        "${MAVEN}/org/codehaus/woodstox/stax2-api/${STAX2_API_VERSION}/stax2-api-${STAX2_API_VERSION}.jar" \
    \
    # ── AWS / S3 ───────────────────────────────────────────────────────────────
    && curl -fsSL -o /opt/flink/lib/hadoop-aws-${HADOOP_VERSION}.jar \
        "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar" \
    && curl -fsSL -o /opt/flink/lib/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
        "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
    \
    # ── Flink S3 filesystem plugin ─────────────────────────────────────────────
    # IMPORTANT: goes in plugins/s3-fs-hadoop/, NOT lib/.
    # Flink's plugin mechanism isolates classloaders — putting it in lib/
    # causes classloader conflicts with the hadoop-* jars above.
    && mkdir -p /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-${FLINK_VERSION}.jar \
          /opt/flink/plugins/s3-fs-hadoop/ \
    \
    && rm -rf /tmp/jars

# ── Hadoop S3A config — two-layer injection ───────────────────────────────────
#
# Layer 1 (primary): bundle core-site.xml inside a JAR in /opt/flink/lib/.
#   Hadoop's Configuration calls ClassLoader.getResource("core-site.xml")
#   at static init time, searching every JAR on the classpath. This fires
#   before ANY FileSystem.get() call — no timing dependency, no env var,
#   no operator interception.
#
# Layer 2 (fallback): also copy to /opt/flink/hadoop-conf/ for
#   env.hadoop.conf.dir in flinkConfiguration.
#
# Uses python3 stdlib zipfile — zip/jar commands not in base image.
RUN mkdir -p /opt/flink/hadoop-conf
COPY core-site.xml /opt/flink/hadoop-conf/core-site.xml
RUN python3 -c "\
import zipfile; \
z = zipfile.ZipFile('/opt/flink/lib/hadoop-conf-bundle.jar', 'w', zipfile.ZIP_STORED); \
z.write('/opt/flink/hadoop-conf/core-site.xml', 'core-site.xml'); \
z.close(); \
print('hadoop-conf-bundle.jar created:', [i.filename for i in zipfile.ZipFile('/opt/flink/lib/hadoop-conf-bundle.jar').infolist()])"

# ── Application source ────────────────────────────────────────────────────────
WORKDIR /opt/flink/jobs
COPY retail_job.py   .
COPY transformers.py .
COPY models.py       .

CMD ["python3", "retail_job.py"]