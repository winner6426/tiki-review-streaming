# Spark 3.5.5 + connector Kafka + Delta Lake 3.3 + driver Postgres, tải sẵn vào image
# để không phải dùng --packages (tải lại mỗi lần chạy, và worker cũng cần jar).
FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root
ARG SPARK_VERSION=3.5.5
ARG DELTA_VERSION=3.3.0
ARG MAVEN=https://repo1.maven.org/maven2

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

RUN cd /opt/spark/jars && \
    curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar && \
    curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar && \
    curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar && \
    curl -fsSLO ${MAVEN}/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar && \
    curl -fsSLO ${MAVEN}/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar && \
    curl -fsSLO ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

# API Python của Delta (DeltaTable, MERGE). --no-deps vì pyspark đã có sẵn trong image
RUN pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION} importlib_metadata

# Thư viện model sentiment (chạy trong pandas_udf trên executor): torch bản CPU + transformers + sklearn
COPY requirements-ml.txt /tmp/requirements-ml.txt
RUN pip install --no-cache-dir torch==2.5.1 --index-url https://download.pytorch.org/whl/cpu && \
    pip install --no-cache-dir -r /tmp/requirements-ml.txt

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV PYTHONPATH=/opt/app
WORKDIR /opt/app
