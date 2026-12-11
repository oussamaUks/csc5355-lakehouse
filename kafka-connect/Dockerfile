# =====================================================================
# Kafka Connect worker image = Apache Kafka (same version as the brokers)
#                             + Debezium PostgreSQL source plugin
#                             + Apache Iceberg sink plugin
# Plugins are assembled from Maven Central in a build stage (each plugin in its own folder
# -> Kafka Connect loads each one in an isolated class loader).
# =====================================================================
ARG KAFKA_VERSION=3.9.0

FROM maven:3.9-eclipse-temurin-21 AS plugins
ARG ICEBERG_CONNECT_VERSION=1.10.0
ARG HADOOP_VERSION=3.4.1
ARG DEBEZIUM_VERSION=3.0.7.Final
WORKDIR /build
COPY pom-iceberg.xml pom-debezium.xml ./
# Kafka / logging jars are provided by the worker itself -> excluded from the plugin folders
RUN mvn -B -q -f pom-iceberg.xml -Diceberg.version=${ICEBERG_CONNECT_VERSION} -Dhadoop.version=${HADOOP_VERSION} \
        org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies \
        -DincludeScope=runtime \
        -DexcludeGroupIds=org.apache.kafka,org.slf4j,ch.qos.reload4j,ch.qos.logback,log4j \
        -DoutputDirectory=/plugins/iceberg-sink \
 && mvn -B -q -f pom-debezium.xml -Ddebezium.version=${DEBEZIUM_VERSION} \
        org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies \
        -DincludeScope=runtime \
        -DexcludeGroupIds=org.apache.kafka,org.slf4j \
        -DoutputDirectory=/plugins/debezium-postgres \
 && echo "iceberg-sink jars: $(ls /plugins/iceberg-sink | wc -l)   debezium jars: $(ls /plugins/debezium-postgres | wc -l)" \
 && ls /plugins/iceberg-sink | grep -E "iceberg-kafka-connect|iceberg-aws" \
 && ls /plugins/debezium-postgres | grep -E "debezium-connector-postgres|postgresql"

FROM apache/kafka:${KAFKA_VERSION}
COPY --from=plugins /plugins /opt/connect-plugins
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh"]
