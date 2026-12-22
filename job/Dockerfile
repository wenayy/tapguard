FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -q -B package

FROM flink:1.20.3-scala_2.12-java17
ADD --chown=flink:flink --chmod=644 https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
COPY --from=build --chown=flink:flink /src/target/tapguard-job.jar /opt/flink/usrlib/
RUN mkdir -p /checkpoints && chown flink:flink /checkpoints
