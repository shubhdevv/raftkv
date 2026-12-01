# Build with a JDK, run on a slim JRE. No Maven needed: the project has zero dependencies.
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY src ./src
COPY scripts ./scripts
RUN bash scripts/build.sh

FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /src/target/raftkv.jar /app/raftkv.jar
RUN useradd --system --create-home raft && mkdir -p /data && chown raft /data
USER raft
VOLUME ["/data"]
EXPOSE 9000
ENTRYPOINT ["java", "-jar", "/app/raftkv.jar"]
