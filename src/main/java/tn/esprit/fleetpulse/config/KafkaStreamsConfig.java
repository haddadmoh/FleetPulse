package tn.esprit.fleetpulse.config;

import org.apache.kafka.streams.StreamsConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;
import org.springframework.context.annotation.Bean;

import java.util.HashMap;
import java.util.Map;

/**
 * Enables and configures the Kafka Streams runtime that Alert Evaluator
 * runs on. This is separate from the plain consumer/producer config --
 * Kafka Streams manages its own client underneath, with its own settings.
 *
 * application.id is Kafka Streams' equivalent of a consumer group id, but
 * with a wider role: it also names the internal topics Streams creates
 * automatically (the state store's changelog, and any repartition topics
 * the join might need). Changing this value later effectively starts a
 * fresh application from Kafka Streams' point of view -- its state store
 * history would not carry over.
 */
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration kStreamsConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fleetpulse-alert-evaluator");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // How far behind wall-clock time Streams waits before considering a
        // windowed aggregation "final" for a given window. Kept small for a
        // dev/demo environment where we want to see results quickly rather
        // than waiting out a long grace period.
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/fleetpulse-streams-state");

        return new KafkaStreamsConfiguration(props);
    }
}