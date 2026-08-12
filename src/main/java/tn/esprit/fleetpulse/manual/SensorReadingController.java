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
    //
    // temperature/speed/battery are optional overrides -- omit them for the
    // old random-in-cold-chain-range behavior, or set one to inject a
    // controlled outlier (e.g. to trigger a STATISTICAL_DEVIATION alert
    // against a truck's already-built-up baseline without waiting for the
    // simulator's random walk to drift there on its own).
    @PostMapping("/simulate")
    public SensorReading simulate(
            @RequestParam String truckId,
            @RequestParam(required = false) Double temperature,
            @RequestParam(required = false) Double speed,
            @RequestParam(required = false) Double battery
    ) {
        var random = ThreadLocalRandom.current();

        SensorReading reading = new SensorReading(
                SensorReading.CURRENT_SCHEMA_VERSION,     // schemaVersion
                UUID.randomUUID().toString(),             // eventId -- new, unique per call
                truckId,
                Instant.now(),                            // recordedAt
                36.8 + random.nextDouble(-0.05, 0.05),     // latitude, small jitter
                10.2 + random.nextDouble(-0.05, 0.05),     // longitude, small jitter
                speed != null ? speed : random.nextDouble(60, 100),               // speed km/h
                temperature != null ? temperature : random.nextDouble(2.0, 8.0),  // temperature C (cold-chain range)
                battery != null ? battery : random.nextDouble(20, 100)            // battery %
        );

        producer.send(reading);
        return reading;
    }
}