FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -B -Dmaven.test.skip=true package

FROM eclipse-temurin:21-jre AS runtime-base
WORKDIR /app
USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]

FROM runtime-base AS verified-runtime
COPY target/message-queues-lab-1.0.0.jar ./app.jar

FROM runtime-base AS runtime
COPY --from=build /build/target/message-queues-lab-1.0.0.jar ./app.jar
