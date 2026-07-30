package tn.esprit.fleetpulse;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class SensorReadingConsumer {

    // concurrency = 3 tells Spring to spin up 3 threads for this listener,
    // one per partition (since our topic now has 3 partitions). Each thread
    // gets assigned a distinct subset of partitions -- never the same
    // partition on two threads at once, that's a hard Kafka guarantee.
    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "sensor-consumer-group",
            concurrency = "3"
    )
    public void listen(
            SensorReading reading,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic
    ) {
        // Thread.currentThread().getName() lets us literally see which of
        // the 3 internal threads picked up this message.
        System.out.printf(
                "[%s] partition=%d truckId=%s temp=%.1f%n",
                Thread.currentThread().getName(),
                partition,
                reading.truckId(),
                reading.temperatureCelsius()
        );
    }
}