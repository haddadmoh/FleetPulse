package tn.esprit.fleetpulse.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * Maps to the readings hypertable. The primary key is composite
 * (event_id, recorded_at) because TimescaleDB requires the partitioning
 * column to be part of any unique index -- see schema.sql for the full
 * reasoning. JPA represents a composite key as an @EmbeddedId, mapped by
 * ReadingId below.
 *
 * This entity has no behaviour -- it's a direct row mapping. The actual
 * idempotency logic (catching a duplicate-key violation and treating it as
 * success) lives in the Persistence Consumer, not here.
 */
@Entity
@Table(name = "readings")
public class ReadingEntity {

    @EmbeddedId
    private ReadingId id;

    @Column(name = "truck_id", nullable = false)
    private String truckId;

    @Column(name = "latitude", nullable = false)
    private double latitude;

    @Column(name = "longitude", nullable = false)
    private double longitude;

    @Column(name = "speed_kmh", nullable = false)
    private double speedKmh;

    @Column(name = "temperature_celsius", nullable = false)
    private double temperatureCelsius;

    @Column(name = "battery_percent", nullable = false)
    private double batteryPercent;

    protected ReadingEntity() {
        // required by JPA
    }

    public ReadingEntity(String eventId, Instant recordedAt, String truckId,
                         double latitude, double longitude, double speedKmh,
                         double temperatureCelsius, double batteryPercent) {
        this.id = new ReadingId(eventId, recordedAt);
        this.truckId = truckId;
        this.latitude = latitude;
        this.longitude = longitude;
        this.speedKmh = speedKmh;
        this.temperatureCelsius = temperatureCelsius;
        this.batteryPercent = batteryPercent;
    }

    public ReadingId getId() {
        return id;
    }
}