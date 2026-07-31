package tn.esprit.fleetpulse.simulator;

import tn.esprit.fleetpulse.contract.SensorReading;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Mutable state for one simulated truck.
 *
 * Values evolve by random walk from their previous value, rather than being
 * drawn fresh and independent each tick. This matters: independent random
 * values have no relationship to each other, so a "temperature trend" would
 * be meaningless, and there would be nothing for the per-truck ordering
 * guarantee to actually protect. With a walk, reading N+1 is related to
 * reading N -- a rising temperature is a real rising trend, and processing
 * two readings out of order would be visibly, checkably wrong.
 */
public class TruckState {

    private final String truckId;

    private double latitude;
    private double longitude;
    private double headingDegrees;
    private double speedKmh;
    private double temperatureCelsius;
    private double batteryPercent;

    public TruckState(String truckId, double originLat, double originLon) {
        var rnd = ThreadLocalRandom.current();
        this.truckId = truckId;
        this.latitude = originLat + rnd.nextDouble(-0.05, 0.05);
        this.longitude = originLon + rnd.nextDouble(-0.05, 0.05);
        this.headingDegrees = rnd.nextDouble(0, 360);
        this.speedKmh = rnd.nextDouble(60, 90);
        this.temperatureCelsius = rnd.nextDouble(3.0, 6.0); // chilled setpoint ~4C
        this.batteryPercent = rnd.nextDouble(60, 100);
    }

    /** Advances this truck one tick and returns the reading to publish. */
    public SensorReading tick() {
        var rnd = ThreadLocalRandom.current();

        // Heading wanders a little each tick, so the route curves rather
        // than jumping to a brand new direction every time.
        headingDegrees = (headingDegrees + rnd.nextDouble(-10, 10) + 360) % 360;

        // Speed drifts within a plausible band instead of jumping randomly.
        speedKmh = clamp(speedKmh + rnd.nextDouble(-5, 5), 0, 120);

        // Move the position a small step in the current heading.
        double km = speedKmh * (3.0 / 3600.0); // distance covered in a 3-second tick
        double rad = Math.toRadians(headingDegrees);
        latitude = clamp(latitude + (km * Math.cos(rad)) / 111.0, -90, 90);
        longitude += (km * Math.sin(rad)) / (111.0 * Math.cos(Math.toRadians(latitude)));

        // Temperature random-walks around a 4C setpoint, with a weak pull
        // back toward it -- excursions happen, but don't run away forever.
        double pullToSetpoint = (4.0 - temperatureCelsius) * 0.05;
        temperatureCelsius = clamp(temperatureCelsius + pullToSetpoint + rnd.nextDouble(-0.3, 0.4), -40, 60);

        // Battery drains slowly, "recharges" once it gets low, simulating a depot stop.
        batteryPercent -= rnd.nextDouble(0.02, 0.1);
        if (batteryPercent <= 5.0) {
            batteryPercent = 100.0;
        }

        return new SensorReading(
                SensorReading.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID().toString(),
                truckId,
                Instant.now(),
                round(latitude, 5),
                round(longitude, 5),
                round(speedKmh, 1),
                round(temperatureCelsius, 2),
                round(batteryPercent, 1)
        );
    }

    private static double clamp(double v, double min, double max) {
        return Math.max(min, Math.min(max, v));
    }

    private static double round(double v, int places) {
        double f = Math.pow(10, places);
        return Math.round(v * f) / f;
    }

    public String getTruckId() {
        return truckId;
    }
}