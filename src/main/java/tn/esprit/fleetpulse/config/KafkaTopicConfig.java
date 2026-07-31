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
}