package tn.esprit.fleetpulse.manual;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tn.esprit.fleetpulse.contract.SensorReading;
import tn.esprit.fleetpulse.producer.SensorReadingProducer;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@RestController
public class SensorReadingController {

    private final SensorReadingProducer producer;

    public SensorReadingController(SensorReadingProducer producer) {
        this.producer = producer;
    }

    // Manual trigger for testing, before we build the scheduled simulator.
    // Test with:
    // curl.exe -X POST "http://localhost:8081/simulate?truckId=truck-1"
    @PostMapping("/simulate")
    public SensorReading simulate(@RequestParam String truckId) {
        var random = ThreadLocalRandom.current();

        SensorReading reading = new SensorReading(
                SensorReading.CURRENT_SCHEMA_VERSION,     // schemaVersion
                UUID.randomUUID().toString(),             // eventId -- new, unique per call
                truckId,
                Instant.now(),                            // recordedAt
                36.8 + random.nextDouble(-0.05, 0.05),     // latitude, small jitter
                10.2 + random.nextDouble(-0.05, 0.05),     // longitude, small jitter
                random.nextDouble(60, 100),                // speed km/h
                random.nextDouble(2.0, 8.0),               // temperature C (cold-chain range)
                random.nextDouble(20, 100)                 // battery %
        );

        producer.send(reading);
        return reading;
    }
}