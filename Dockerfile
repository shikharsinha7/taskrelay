# syntax=docker/dockerfile:1
# Two stages: build the jar with the Maven wrapper, then run it on a JRE. `docker compose up --build` uses this file.
# API and workers run this same image; their settings decide which role a container plays.

# What ~/.m2 starts with: nothing, so the first build on a machine downloads Maven and the dependencies. CI has them already
# from the tests, and puts them here with "--build-context m2=$HOME/.m2".
FROM scratch AS m2

FROM eclipse-temurin:25-jdk AS build
# mvnw downloads Maven's .zip when unzip is installed and its .tar.gz when it isn't. The image has no unzip, so
# install it: every environment then downloads the same file, and the checksum pinned in
# .mvn/wrapper/maven-wrapper.properties can verify it.
RUN apt-get update && apt-get install -y --no-install-recommends unzip && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY taskrelay-core/ taskrelay-core/
COPY taskrelay-app/ taskrelay-app/
# The cache mount keeps ~/.m2 (Maven itself and all dependencies) between builds, so a rebuild only recompiles.
RUN --mount=type=cache,target=/root/.m2,from=m2 \
    ./mvnw -B -ntp -DskipTests package && cp taskrelay-app/target/taskrelay.jar /taskrelay.jar

FROM eclipse-temurin:25-jre
RUN useradd --system --uid 10001 --no-create-home relay
COPY --from=build /taskrelay.jar /app/taskrelay.jar
USER relay
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/taskrelay.jar"]
