ARG SERVICE

FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace
ARG SERVICE
COPY pom.xml .
COPY shared-events shared-events
COPY api-gateway api-gateway
COPY order-service order-service
COPY inventory-service inventory-service
COPY payment-service payment-service
COPY notification-service notification-service
COPY fraud-detection-service fraud-detection-service
COPY simulation-engine simulation-engine
RUN mvn -q -pl ${SERVICE} -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
ARG SERVICE
COPY --from=build /workspace/${SERVICE}/target/${SERVICE}-1.0.0.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
