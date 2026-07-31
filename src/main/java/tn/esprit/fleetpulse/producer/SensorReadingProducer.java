package tn.esprit.fleetpulse.producer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import tn.esprit.fleetpulse.contract.SensorReading;

@Service
public class SensorReadingProducer {

    private final KafkaTemplate<String, SensorReading> kafkaTemplate;

    @Value("${app.kafka.topic}")
    private String topic;

    public SensorReadingProducer(KafkaTemplate<String, SensorReading> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(SensorReading reading) {
        // Using truckId as the message KEY (not just the value) matters:
        // Kafka guarantees all messages with the same key land in the same
        // partition, in order. So all of truck-1's readings stay ordered
        // relative to each other, even though the topic has multiple partitions.
        kafkaTemplate.send(topic, reading.truckId(), reading);
        System.out.println("Produced reading: " + reading);
    }
}
