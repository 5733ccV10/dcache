FROM eclipse-temurin:21-jre
COPY target/dcache-0.0.1-SNAPSHOT.jar /app/dcache.jar
ENTRYPOINT ["java", "-jar", "/app/dcache.jar"]