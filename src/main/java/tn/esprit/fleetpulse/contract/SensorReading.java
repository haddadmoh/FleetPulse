package tn.esprit.fleetpulse.contract;

import java.time.Instant;

/**
 * SensorReading, contract version 1.
 *
 * This is the shape of every message on the sensor-readings topic. Once a
 * consumer depends on a field, changing its meaning breaks that consumer
 * silently at runtime -- so this record is the one thing every other
 * component depends on, and it depends on nothing itself.
 */
public record SensorReading(

        /** Contract version. 1 for this release. */
        int schemaVersion,

        /**
         * Unique per emission. This is the idempotency key: how a consumer
         * recognises an event it has already handled, after a crash, a
         * rebalance, or a deliberate replay. Without this field, a consumer
         * cannot tell a redelivered event from a brand new one.
         */
        String eventId,

        /**
         * Vehicle identity, and also the Kafka message key. Kafka routes
         * records by hashing the key, so keying on truckId guarantees all
         * of one truck's readings land on the same partition, in order.
         */
        String truckId,

        /** When the measurement was taken (not when Kafka received it). */
        Instant recordedAt,

        double latitude,
        double longitude,
        double speedKmh,
        double temperatureCelsius,
        double batteryPercent
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;
}