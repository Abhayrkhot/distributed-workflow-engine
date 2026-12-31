# syntax=docker/dockerfile:1
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY core core
COPY worker worker
COPY engine engine
COPY demo demo
COPY bench bench
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -T1C package -DskipTests \
 && java -Djarmode=tools -jar engine/target/workflow-engine-exec.jar extract --layers --launcher --destination /out/engine \
 && java -Djarmode=tools -jar demo/target/workflow-demo.jar extract --layers --launcher --destination /out/demo

FROM eclipse-temurin:21-jre-alpine AS runtime
RUN addgroup -S -g 10001 app && adduser -S -u 10001 app -G app
WORKDIR /app
USER 10001
# A restarted dependency can have a new address. The JVM would keep using the old one for 30 s.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "-Dsun.net.inetaddr.ttl=3", "org.springframework.boot.loader.launch.JarLauncher"]

FROM runtime AS engine
COPY --from=build /out/engine/dependencies/ /out/engine/spring-boot-loader/ /out/engine/snapshot-dependencies/ /out/engine/application/ ./
EXPOSE 8080

FROM runtime AS demo
COPY --from=build /out/demo/dependencies/ /out/demo/spring-boot-loader/ /out/demo/snapshot-dependencies/ /out/demo/application/ ./
EXPOSE 8080

FROM runtime AS bench
COPY --from=build /src/bench/target/workflow-bench.jar ./
ENTRYPOINT ["java", "-Dsun.net.inetaddr.ttl=1", "-jar", "workflow-bench.jar"]
