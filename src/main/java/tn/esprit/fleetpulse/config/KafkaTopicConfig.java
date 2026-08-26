package tn.esprit.fleetpulse.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Declares the sensor-readings topic in code instead of creating it by hand
 * on the CLI. Spring's KafkaAdmin applies this bean at startup, so the
 * topology exists automatically on any environment running this app --
 * a fresh machine, a teammate's setup, the eventual Kubernetes cluster --
 * without anyone needing to remember a manual command.
 *
 * Replication factor is 1 here because the local broker is a single node;
 * a single broker cannot hold more than one copy of anything. The
 * orchestrated environment (multi-broker, Strimzi) will use a different
 * replication factor supplied by its own topic definitions, not this class.
 *
 * Caution: KafkaAdmin will raise an existing topic's partition count to
 * match this if it's lower, but will never lower it, and raising it rehashes
 * keys to different partitions -- breaking per-truck ordering across the
 * change. This is a one-time decision, not something to tune casually later.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topic}")
    private String sensorReadingsTopic;

    @Bean
    public NewTopic sensorReadingsTopic() {
        return TopicBuilder.name(sensorReadingsTopic)
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Value("${app.kafka.registry-topic}")
    private String fleetRegistryTopic;

    /**
     * Compacted, not time-retained: Kafka keeps only the latest record per
     * truckId, forever, instead of deleting after a fixed period. This is
     * what makes fleet-registry state (current truck identity) rather than
     * history (like sensor-readings). Same partition count as
     * sensor-readings -- required for the Alert Evaluator's join later,
     * since a stream-table join needs both topics to have matching
     * partitioning so the same task always sees a truck's readings and
     * that truck's registry entry together.
     */
    @Bean
    public NewTopic fleetRegistryTopic() {
        return TopicBuilder.name(fleetRegistryTopic)
                .partitions(6)
                .replicas(1)
                .compact()
                .build();
    }

    @Value("${app.kafka.alerts-topic}")
    private String alertsTopic;

    @Bean
    public NewTopic alertsTopic() {
        return TopicBuilder.name(alertsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Value("${app.kafka.dlt-topic:${app.kafka.topic}.DLT}")
    private String sensorReadingsDltTopic;

    /**
     * Where a sensor-readings message lands if a consumer's deserializer
     * can't parse it (see KafkaErrorHandlingConfig, DltInspectorConsumer).
     * One partition: DLT volume is expected to be rare, and the Inspector
     * reads it as a single human-reviewed stream -- no ordering or
     * throughput reason to shard it. Named by nested default so it always
     * tracks app.kafka.topic without a second property to keep in sync.
     */
    @Bean
    public NewTopic sensorReadingsDltTopic() {
        return TopicBuilder.name(sensorReadingsDltTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }
}