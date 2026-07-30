package tn.esprit.fleetpulse;

import java.time.Instant;

public record SensorReading(
        String truckId,
        Instant timestamp,
        double latitude,
        double longitude,
        double speedKmh,
        double temperatureCelsius,
        double batteryPercent
) {
}