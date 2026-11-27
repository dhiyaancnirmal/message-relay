FROM maven:3.10.0-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/target/message-relay-0.1.0.jar /app/message-relay.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/message-relay.jar"]
