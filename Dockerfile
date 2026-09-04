# Build stage: full JDK, only present in the final image's history, not its
# layers -- discarded once the jar is copied out below.
FROM eclipse-temurin:23-jdk AS build
WORKDIR /app

# Wrapper + pom copied first, source last: dependency resolution is the slow
# part, and this ordering means a source-only change doesn't invalidate the
# dependency-download layer on rebuild.
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN chmod +x mvnw && ./mvnw dependency:go-offline -B

COPY src ./src
RUN ./mvnw clean package -DskipTests -B

# Runtime stage: JRE only -- this image never compiles anything, so it has
# no reason to carry a compiler.
FROM eclipse-temurin:23-jre AS runtime
WORKDIR /app

RUN groupadd --system fleetpulse && useradd --system --gid fleetpulse fleetpulse
COPY --from=build /app/target/*.jar app.jar
RUN chown fleetpulse:fleetpulse app.jar
USER fleetpulse

EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]
