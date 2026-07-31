package tn.esprit.fleetpulse.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.contract.SensorReading;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Phase A verification consumer. Temporary -- this gets replaced by the real
 * Persistence and Alert Evaluation consumers in Phase B. Its only job here is
 * to prove two things automatically, instead of us eyeballing the log:
 *
 *  1. A truck's readings always land on the same partition (the key is
 *     working).
 *  2. Within a partition, offsets for a given truck only ever increase (no
 *     out-of-order delivery).
 *
 * concurrency = 6 matches the topic's 6 partitions, so each thread owns
 * exactly one partition -- the maximum useful parallelism here. Setting it
 * higher would leave threads permanently idle with nothing to consume.
 */
@Component
public class SensorReadingConsumer {

    private final Map<String, Integer> partitionByTruck = new ConcurrentHashMap<>();
    private final Map<String, Long> lastOffsetByTruck = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "sensor-consumer-group",
            concurrency = "6"
    )
    public void listen(
            SensorReading reading,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        Integer previousPartition = partitionByTruck.put(reading.truckId(), partition);
        if (previousPartition != null && previousPartition != partition) {
            System.err.printf("INVARIANT BROKEN: %s moved from partition %d to %d%n",
                    reading.truckId(), previousPartition, partition);
        }

        Long previousOffset = lastOffsetByTruck.put(reading.truckId(), offset);
        if (previousOffset != null && offset <= previousOffset) {
            System.err.printf("INVARIANT BROKEN: %s offset went from %d to %d%n",
                    reading.truckId(), previousOffset, offset);
        }

        System.out.printf(
                "[%s] partition=%d offset=%d truckId=%s temp=%.1f%n",
                Thread.currentThread().getName(),
                partition,
                offset,
                reading.truckId(),
                reading.temperatureCelsius()
        );
    }
}