package tn.esprit.fleetpulse.persistence;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.contract.SensorReading;

/**
 * Writes every reading to the database. This is the audit trail -- the
 * component that answers "prove truck-14 stayed under 8C between 2pm and 6pm".
 *
 * Independent consumer group ("fleetpulse.persistence"): this consumer
 * receives every reading regardless of what the Alert Evaluator (a separate
 * group) does with it. If this consumer falls behind because the database is
 * slow, alerting is completely unaffected -- that decoupling is the actual
 * point of the architecture, not just a diagram.
 *
 * Idempotency: eventId + recordedAt is the table's primary key (see
 * schema.sql). If this exact reading was already written -- because of a
 * rebalance, a crash between processing and offset commit, or a deliberate
 * replay from the dead-letter topic later -- the insert raises a
 * DataIntegrityViolationException. That's caught here and treated as a
 * successful no-op: the row already exists, which is exactly the outcome we
 * wanted, so there's nothing further to do.
 */
@Component
public class PersistenceConsumer {

    private final ReadingRepository repository;

    public PersistenceConsumer(ReadingRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "fleetpulse.persistence",
            concurrency = "6"
    )
    public void persist(SensorReading reading) {
        ReadingEntity entity = new ReadingEntity(
                reading.eventId(),
                reading.recordedAt(),
                reading.truckId(),
                reading.latitude(),
                reading.longitude(),
                reading.speedKmh(),
                reading.temperatureCelsius(),
                reading.batteryPercent()
        );

        try {
            repository.save(entity);
        } catch (DataIntegrityViolationException duplicate) {
            System.out.printf("Duplicate reading ignored: eventId=%s truckId=%s%n",
                    reading.eventId(), reading.truckId());
        }
    }
}