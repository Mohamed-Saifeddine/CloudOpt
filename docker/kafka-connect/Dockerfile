# Kafka Connect with the Debezium PostgreSQL connector.
# Debezium no longer publishes its images to Docker Hub (only quay.io), so the
# image is built from Apache Kafka plus the connector archive from Maven Central.
# Debezium 3.8.0 is built against Kafka 4.4.0.
FROM apache/kafka:4.4.0

ARG DEBEZIUM_VERSION=3.8.0.Final
ARG MAVEN=https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres

USER root
RUN mkdir -p /opt/kafka/plugins \
    && cd /tmp \
    && wget -q "${MAVEN}/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
    && wget -q "${MAVEN}/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz.sha1" \
    && echo "$(cat debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz.sha1)  debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" | sha1sum -c - \
    && tar -xzf "debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" -C /opt/kafka/plugins \
    && rm -f /tmp/debezium-connector-postgres-* \
    && chown -R appuser:appuser /opt/kafka/plugins

COPY --chmod=644 connect-distributed.properties /opt/kafka/config/cloudopt-connect.properties

USER appuser
EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/cloudopt-connect.properties"]
