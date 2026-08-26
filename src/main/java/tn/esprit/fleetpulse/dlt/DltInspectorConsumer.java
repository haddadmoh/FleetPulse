package tn.esprit.fleetpulse.dlt;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * Consumes sensor-readings.DLT and keeps the most recent entries in memory
 * for DltInspectorController's read-only endpoint. Reads raw byte[]
 * key/value via the "properties" override below -- a DLT record's payload
 * is, by definition, exactly the bytes some consumer's deserializer
 * couldn't parse, so nothing here should assume it's valid JSON.
 *
 * This is meant to be the single place any sensor-readings consumer's DLT
 * traffic ends up: today only PersistenceConsumer publishes here (via
 * KafkaErrorHandlingConfig), but the Alert Evaluator or a future consumer
 * can start publishing to this same topic later without this class -- or
 * the Inspector endpoint -- needing to change.
 */
@Component
public class DltInspectorConsumer {

    private static final int MAX_ENTRIES = 100;

    private final Deque<DltEntry> entries = new ArrayDeque<>();

    @KafkaListener(
            topics = "${app.kafka.dlt-topic:${app.kafka.topic}.DLT}",
            groupId = "fleetpulse.dlt-inspector",
            properties = {
                    "key.deserializer:org.apache.kafka.common.serialization.ByteArrayDeserializer",
                    "value.deserializer:org.apache.kafka.common.serialization.ByteArrayDeserializer"
            }
    )
    public synchronized void inspect(ConsumerRecord<byte[], byte[]> record) {
        entries.addFirst(toEntry(record));
        while (entries.size() > MAX_ENTRIES) {
            entries.removeLast();
        }
    }

    public synchronized List<DltEntry> recent() {
        return List.copyOf(entries);
    }

    private DltEntry toEntry(ConsumerRecord<byte[], byte[]> record) {
        return new DltEntry(
                record.partition(),
                record.offset(),
                decodeString(record.key()),
                decodeString(record.value()),
                headerString(record, KafkaHeaders.DLT_EXCEPTION_FQCN),
                headerString(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE),
                headerString(record, KafkaHeaders.DLT_ORIGINAL_TOPIC),
                headerInt(record, KafkaHeaders.DLT_ORIGINAL_PARTITION),
                headerLong(record, KafkaHeaders.DLT_ORIGINAL_OFFSET),
                Instant.now()
        );
    }

    private String decodeString(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    private String headerString(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private Integer headerInt(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null || header.value().length != Integer.BYTES
                ? null
                : ByteBuffer.wrap(header.value()).getInt();
    }

    private Long headerLong(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null || header.value().length != Long.BYTES
                ? null
                : ByteBuffer.wrap(header.value()).getLong();
    }
}
