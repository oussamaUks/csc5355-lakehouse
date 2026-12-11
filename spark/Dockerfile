# =====================================================================
# Spark 3.5 + Apache Iceberg runtime (Phase 5)
# Stage 1 downloads the two Iceberg jars from Maven Central (same approach as kafka-connect/).
# Stage 2 = official apache/spark image + the jars in $SPARK_HOME/jars (on the classpath of
#           the master, the workers, every executor and spark-submit).
# =====================================================================
ARG SPARK_VERSION=3.5.8
ARG ICEBERG_VERSION=1.10.0

FROM maven:3.9-eclipse-temurin-21 AS jars
ARG ICEBERG_VERSION
RUN mkdir /jars \
 && for a in iceberg-spark-runtime-3.5_2.12 iceberg-aws-bundle; do \
      mvn -q org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy \
          -Dartifact=org.apache.iceberg:$a:${ICEBERG_VERSION} -DoutputDirectory=/jars || exit 1; \
    done \
 && ls -l /jars

FROM apache/spark:${SPARK_VERSION}-java17-python3
COPY --from=jars /jars/*.jar /opt/spark/jars/
# writable scratch / work dirs for the non-root "spark" user of the base image
USER root
RUN mkdir -p /tmp/spark-work /tmp/spark-events && chown -R spark:spark /tmp/spark-work /tmp/spark-events
USER spark
ENV SPARK_WORKER_DIR=/tmp/spark-work \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH
WORKDIR /opt/spark/jobs
