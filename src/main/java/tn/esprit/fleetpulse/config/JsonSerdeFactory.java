package tn.esprit.fleetpulse.config;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

/**
 * Builds a Kafka Streams Serde (paired serializer + deserializer) for a
 * given type, backed by the same Jackson-3-native JSON classes used
 * elsewhere in the app (JacksonJsonSerializer / JacksonJsonDeserializer).
 *
 * Kafka Streams needs a Serde per type flowing through the topology --
 * unlike @KafkaListener, it doesn't read serializer/deserializer settings
 * from application.properties. This is a small factory so we don't repeat
 * the same wiring for SensorReading, FleetVehicle, and Alert separately.
 */
public final class JsonSerdeFactory {

    private JsonSerdeFactory() {
    }

    public static <T> Serde<T> forType(Class<T> targetType) {
        JacksonJsonSerializer<T> serializer = new JacksonJsonSerializer<>();

        JacksonJsonDeserializer<T> deserializer = new JacksonJsonDeserializer<>(targetType);
        // Same reasoning as the consumer-side properties in
        // application.properties: don't fail on a field a newer producer
        // added that this consumer doesn't know about yet (section 3.4 of
        // the spec, backward compatibility).
        deserializer.ignoreTypeHeaders();
        deserializer.setUseTypeMapperForKey(false);

        return Serdes.serdeFrom(serializer, deserializer);
    }
}