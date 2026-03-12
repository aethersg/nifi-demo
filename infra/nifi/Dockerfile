ARG NIFI_VERSION=2.8.0

FROM alpine:3.21 AS jdbc
ARG POSTGRES_JDBC_VERSION=42.7.7
RUN wget -O /tmp/postgresql.jar "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

FROM apache/nifi:${NIFI_VERSION}
COPY --from=jdbc /tmp/postgresql.jar /opt/nifi/nifi-current/lib/postgresql.jar
