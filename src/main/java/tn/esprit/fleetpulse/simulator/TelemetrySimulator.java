package tn.esprit.fleetpulse.simulator;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.producer.SensorReadingProducer;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Emits one SensorReading per simulated truck on a fixed schedule.
 *
 * This replaces the manual /simulate endpoint. A continuously running fleet
 * is what makes later phases meaningful -- consumer lag only exists under
 * sustained load, and per-truck ordering is only worth checking across many
 * readings, not one curl call.
 */
@Component
public class TelemetrySimulator {

    private final SensorReadingProducer producer;

    @Value("${fleetpulse.simulator.fleet-size:10}")
    private int fleetSize;

    @Value("${fleetpulse.simulator.origin-latitude:36.8065}")
    private double originLatitude;

    @Value("${fleetpulse.simulator.origin-longitude:10.1815}")
    private double originLongitude;

    private final Map<String, TruckState> fleet = new LinkedHashMap<>();

    public TelemetrySimulator(SensorReadingProducer producer) {
        this.producer = producer;
    }

    @PostConstruct
    void initialiseFleet() {
        for (int i = 1; i <= fleetSize; i++) {
            String id = "truck-" + i;
            fleet.put(id, new TruckState(id, originLatitude, originLongitude));
        }
        System.out.println("Simulator initialised with " + fleetSize + " trucks");
    }

    // Runs every fleetpulse.simulator.interval-ms milliseconds (default 3000).
    // Each run, every truck advances one tick and its reading is published.
    @Scheduled(fixedRateString = "${fleetpulse.simulator.interval-ms:3000}")
    public void emit() {
        for (TruckState truck : fleet.values()) {
            producer.send(truck.tick());
        }
    }
}