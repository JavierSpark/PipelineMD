# Build with Gradle, run on a JRE. Context is doctor/.
FROM gradle:8.14.3-jdk21 AS build
WORKDIR /src
COPY settings.gradle.kts build.gradle.kts ./
COPY src ./src
RUN gradle --no-daemon -q installDist

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /src/build/install/doctor /app
RUN mkdir -p /evidence
ENTRYPOINT ["/app/bin/doctor"]
CMD ["--help"]
