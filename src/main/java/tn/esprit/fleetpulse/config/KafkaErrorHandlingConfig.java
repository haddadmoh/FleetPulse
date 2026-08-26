package tn.esprit.fleetpulse.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/**
 * Wires DLT (dead-letter topic) handling for every plain @KafkaListener
 * consumer in the app -- currently just PersistenceConsumer, but this bean
 * applies to any @KafkaListener that uses the default container factory,
 * so a future consumer gets the same protection automatically.
 *
 * Without this, a malformed message on sensor-readings would stall that
 * consumer's partition forever: Spring Kafka retries a record it can't
 * process indefinitely by default, and a message that fails to deserialize
 * will fail identically every single retry.
 *
 * How a failure gets here: ErrorHandlingDeserializer (configured in
 * application.properties, wrapping the real JacksonJsonDeserializer) catches
 * the parse failure per-record instead of letting it escape poll(). That
 * failure surfaces as a DeserializationException, which this
 * DefaultErrorHandler is told never to retry -- retrying an unparsable
 * message can't ever succeed -- and hands straight to the recoverer.
 *
 * The recoverer republishes using a dedicated String/byte[] KafkaTemplate,
 * not the app's normal JSON one: the value's original bytes are exactly
 * what failed to parse, so they must land on the DLT unchanged, not
 * re-serialized -- hence ByteArraySerializer for the value. The key is
 * String, not byte[], because only the VALUE deserializer is wrapped in
 * ErrorHandlingDeserializer (see application.properties); the key
 * deserializer is plain StringDeserializer, so a failed record still
 * carries an already-parsed String key by the time it reaches this
 * recoverer. A byte[]/byte[] template here throws ClassCastException
 * trying to serialize that String key -- caught by hand after DLT
 * publishing silently failed for every test message. That
 * template is built inline below, NOT exposed as its own @Bean -- Spring
 * Boot's Kafka autoconfiguration only creates its default
 * KafkaTemplate<String, Object> (which SensorReadingProducer and
 * FleetRegistryProducer need) when no KafkaTemplate bean already exists,
 * and that check is by raw class, ignoring generics. A second KafkaTemplate
 * bean of any generic type would silently suppress Boot's own and break
 * both producers.
 *
 * Destination topic is set EXPLICITLY via destinationResolver below, not
 * left to DeadLetterPublishingRecoverer's own default -- verified by hand
 * that this Spring Kafka version's actual default is "<source-topic>-dlt"
 * (lowercase, hyphen), not the "<source-topic>.DLT" this app declares in
 * KafkaTopicConfig and reads in DltInspectorConsumer. Relying on the
 * implicit default silently sent every dead letter to a topic nothing ever
 * created or read. The resolver also forces partition -1 (let the producer
 * pick) instead of preserving the original record's partition: the default
 * behavior tries to publish to the same partition index the failure came
 * from, which would throw once a failure came from sensor-readings
 * partition 1-5, since this DLT topic only has 1 partition.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.dlt-topic:${app.kafka.topic}.DLT}")
    private String sensorReadingsDltTopic;

    /**
     * Spring Boot auto-detects this single CommonErrorHandler bean and wires
     * it into the default listener container factory, so no explicit
     * factory configuration is needed for PersistenceConsumer to pick it up.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler() {
        ProducerFactory<String, byte[]> dltProducerFactory = new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class
        ));
        KafkaTemplate<String, byte[]> dltKafkaTemplate = new KafkaTemplate<>(dltProducerFactory);

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltKafkaTemplate,
                (record, exception) -> new TopicPartition(sensorReadingsDltTopic, -1));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 0L));
        handler.addNotRetryableExceptions(DeserializationException.class);
        return handler;
    }
}
