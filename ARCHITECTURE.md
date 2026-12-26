# FleetPulse — Architecture and Design

## 1. Overview

FleetPulse explores Kafka-based event-driven architecture through refrigerated fleet monitoring. Its engineering objectives include partitioning, producers and consumers, consumer groups, reliable message processing, monitoring and stateful stream processing. The fleet is simulated; the application is an engineering prototype rather than a production cold-chain monitoring system.

## 2. Components and data flow

```mermaid
flowchart LR
    S[Telemetry Simulator] --> T[sensor-readings]
    R[Fleet Registry Producer] --> F[fleet-registry]
    T --> P[Persistence Consumer]
    P --> DB[(TimescaleDB)]
    T --> E[Alert Evaluator]
    F --> E
    E --> A[alerts]
    E <--> ST[(Streams State Stores)]
    P -->|Malformed records| D[sensor-readings.DLT]
    D --> I[DLT Inspector REST API]
```

The simulator emits one reading per truck every three seconds for ten trucks. Random-walk telemetry provides evolving temperature, speed and battery measurements. Fleet metadata describes cargo type and refrigeration condition. A separate persistence consumer stores readings while the alert evaluator processes the same telemetry independently.

## 3. Kafka topic design

| Topic | Partitions | Design |
| --- | ---: | --- |
| `sensor-readings` | 6 | Non-compacted telemetry keyed by truck ID |
| `fleet-registry` | 6 | Compacted current fleet metadata keyed by truck ID |
| `alerts` | 3 | Non-compacted alert events |
| `sensor-readings.DLT` | 1 | Malformed records routed from listener error handling |

Partitioning telemetry by truck ID maintains ordering within each truck's partition. Matching partition counts and compatible key partitioning enable the stream-table join. Registry compaction retains the latest metadata per key rather than maintaining a full event history. Alert events remain distinct records. The intended telemetry retention period is seven days, but the explicit broker/topic configuration has not been verified.

## 4. Stateful stream processing

The alert evaluator joins a telemetry KStream with a fleet registry KTable using truck ID. The resulting enriched reading is processed using the Kafka Streams Processor API.

The documented evaluation sequence is:

1. Identify physically implausible measurements as sensor faults; exclude them from baseline updates.
2. Evaluate temperature against cargo-specific thresholds.
3. Evaluate statistical deviations from the vehicle's rolling baseline when preceding rules have not fired.
4. Suppress repeated alerts for the same truck and rule within a configurable window (documented default: 120 seconds).
5. Publish surviving alerts to the `alerts` topic.

Two state stores support this workflow: `truck-baseline-store` and `alert-suppression-store`. Changelog-backed state supports restoration after restarts and partition-local processing across Kafka Streams tasks.

## 5. Anomaly detection

### Statistical baseline

Each truck maintains separate exponentially weighted moving mean and variance estimates for temperature, speed and battery. The documented smoothing factor is 0.1, with a five-reading warm-up period. The most extreme absolute field z-score is compared with a sensitivity threshold based on refrigeration condition. Older units use a lower sigma threshold than newer units.

This approach learns from observations without labeled training data. The alert identifies the individual field responsible for the deviation, preserving interpretable observed values and thresholds.

### Experimental multivariate detection

A custom Isolation Forest implementation explores unsupervised multivariate anomaly scoring. The documented classes include `IsolationForest`, `IsolationTree` and `TruckAnomalyModel`. The available design notes do not establish integration with live alert generation or validation on real fleet measurements. Synthetic-data results demonstrate the mechanism, not real-world detection accuracy.

## 6. Reliability and persistence

The persistence consumer stores telemetry in a TimescaleDB hypertable. A composite primary key (`event_id`, `recorded_at`) supports idempotent insertion when messages are redelivered. The documented manual replay test verified that duplicate delivery did not increase the stored row count.

Listener deserialization errors are routed through Spring Kafka error handling to `sensor-readings.DLT`, preserving original payload bytes. An explicit destination resolver selects the DLT and avoids assuming that source and destination have matching partition counts.

The DLT inspector retains the most recent 100 entries in memory and exposes them through `GET /dlt/sensor-readings`. It is intentionally read-only. This error-handling configuration covers the persistence listener; equivalent Kafka Streams deserialization handling is not established in the available documentation.

## 7. Event contracts

| Contract | Purpose |
| --- | --- |
| `SensorReading` | Vehicle telemetry, timestamp and event identity |
| `FleetVehicle` | Cargo type and refrigeration condition |
| `Alert` | Rule, severity, observed value, threshold and source-event traceability |
| `AlertThresholds` | Static cargo thresholds and refrigeration-dependent sensitivity |

Event records use explicit schema versions to support contract evolution. Alert source-event identifiers allow correlation with triggering telemetry.

## 8. Deployment and delivery

The documented environment runs Kafka in single-broker KRaft mode and TimescaleDB in Docker on a separate VM. Spring Boot connects using environment-specific Kafka and datasource configuration. The repository includes Maven build tooling, a Dockerfile and a Jenkins pipeline definition.

Single-broker operation is suitable for a learning environment but does not demonstrate broker-level high availability. Production deployment would require additional infrastructure and operational validation.

## 9. Known limitations and future improvements

- Telemetry is simulated; anomaly detection has not been validated on real fleet data.
- Isolation Forest integration with the alerting pipeline is not confirmed.
- The stream-table join may omit readings whose registry metadata has not arrived.
- Interactive Queries for inspecting live baseline state are not implemented in the available design notes.
- Kafka Streams-specific malformed-record handling remains unconfirmed.
- Automated test coverage, explicit retention verification and production-scale reliability testing remain improvement areas.

This document describes the available implementation and design records; configuration values and runtime behavior should be checked against the current source before deployment.
