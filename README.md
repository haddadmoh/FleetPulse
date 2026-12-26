# FleetPulse

**Event-driven fleet monitoring and real-time telemetry processing platform.**

FleetPulse is a Java backend application designed to simulate and monitor a refrigerated delivery fleet using Apache Kafka and Kafka Streams. It processes continuous telemetry, persists sensor readings, detects abnormal behavior and generates alerts for potential cold-chain risks.

Developed during a two-month engineering internship, the project explores event-driven architecture, distributed stream processing, reliable message consumption and CI/CD.

## Technology stack

| Component | Technology |
| --- | --- |
| Backend | Java 23, Spring Boot 4.1.0 |
| Messaging | Apache Kafka (KRaft) |
| Stream processing | Kafka Streams |
| Database | TimescaleDB / PostgreSQL, Spring Data JPA |
| Build | Maven |
| Containerization | Docker |
| CI/CD | Jenkins |

## Key features

- Continuous telemetry simulation for 10 refrigerated trucks, with readings every three seconds.
- Partitioned Kafka topics keyed by truck ID for per-vehicle ordering.
- Stream-table joins to enrich telemetry with fleet registry data.
- Cargo-specific temperature thresholds and sensor fault detection.
- Online statistical anomaly detection using exponentially weighted moving averages (EWMA) across temperature, speed and battery level.
- Persistent Kafka Streams state stores for rolling baselines and duplicate alert suppression.
- Idempotent telemetry persistence in TimescaleDB.
- Dead Letter Topic handling for malformed messages in the persistence consumer, with a read-only REST inspection endpoint.
- Versioned event contracts and event identifiers for traceability.
- Experimental custom Isolation Forest implementation for unsupervised multivariate anomaly detection.

## System architecture

```mermaid
flowchart TD
    S[Telemetry Simulator] --> T[sensor-readings]
    R[Fleet Registry Producer] --> F[fleet-registry]
    T --> P[Persistence Consumer]
    P --> DB[(TimescaleDB)]
    T --> E[Kafka Streams Alert Evaluator]
    F --> E
    E <--> B[(Baseline State Store)]
    E <--> A[(Alert Suppression Store)]
    E --> AL[alerts]
    P -->|Deserialization failure| D[sensor-readings.DLT]
    D --> I[DLT Inspector]
    I --> API[REST API]
```

For detailed design decisions and known limitations, see [ARCHITECTURE.md](ARCHITECTURE.md).

## Kafka topics

| Topic | Partitions | Purpose |
| --- | ---: | --- |
| `sensor-readings` | 6 | Continuous vehicle telemetry |
| `fleet-registry` | 6 | Compacted fleet metadata |
| `alerts` | 3 | Generated alert events |
| `sensor-readings.DLT` | 1 | Malformed records from the persistence consumer |

## Getting started

### Prerequisites

- JDK 23
- Apache Kafka broker (KRaft mode)
- TimescaleDB / PostgreSQL instance
- Git
- Docker and Jenkins for containerization and pipeline workflows, as applicable

### Clone and configure

```bash
git clone https://github.com/haddadmoh/FleetPulse.git
cd FleetPulse
git checkout dev
```

Configure `src/main/resources/application.properties` for your Kafka and database environment. The relevant Spring properties include:

```properties
spring.kafka.bootstrap-servers=localhost:9092
spring.datasource.url=jdbc:postgresql://localhost:5432/fleetpulse
spring.datasource.username=${DB_USERNAME}
spring.datasource.password=${DB_PASSWORD}
```

These are example values. Create or configure the required database and schema for your environment before starting the application. Do not commit real credentials.

### Build and run

```bash
./mvnw clean package
./mvnw spring-boot:run
```

On Windows PowerShell, use `./mvnw.cmd` instead of `./mvnw`.

Kafka topics are declared by the application and created at startup when broker permissions allow it. The telemetry simulator starts automatically through Spring scheduling.

### Inspect dead-letter records

```bash
curl http://localhost:8080/dlt/sensor-readings
```

This read-only endpoint exposes recent malformed records for troubleshooting. Adjust the port to match your configuration.

## CI/CD and containerization

The repository includes a `Dockerfile` for application containerization and a `Jenkinsfile` for CI/CD automation. Review their configuration and infrastructure requirements before running the pipeline in a new environment.

## Project scope and limitations

FleetPulse is an engineering prototype using simulated telemetry. The statistical alerting mechanism is implemented; the Isolation Forest component is experimental and is not claimed to be integrated into live alerting or validated against real fleet data. Verification documented so far is primarily manual; automated test coverage and production-scale deployment are future improvements.
