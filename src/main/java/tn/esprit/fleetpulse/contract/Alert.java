package tn.esprit.fleetpulse.contract;

import java.time.Instant;

/**
 * Published to alerts by the Alert Evaluator. Represents one detected
 * problem -- either a hard threshold breach or a statistical deviation
 * from a truck's own recent baseline.
 *
 * sourceEventId links back to the exact SensorReading that triggered this,
 * so an alert is never a dead end -- you can always trace it to the raw
 * measurement that caused it.
 */
public record Alert(
        int schemaVersion,

        /** Unique per alert. Idempotency key for anything consuming alerts later. */
        String alertId,

        /** eventId of the SensorReading that triggered this alert. */
        String sourceEventId,

        /** Message key. */
        String truckId,

        RuleId ruleId,

        /**
         * Which sensor field deviated for a STATISTICAL_DEVIATION alert
         * (the worst-z-score field, see TruckBaseline.mostAnomalous). Null
         * for every other ruleId -- a threshold or sensor-fault alert is
         * already about temperature by definition, so this would be
         * redundant there.
         */
        DeviatedField deviatedField,

        Severity severity,

        /** The measured value that caused this alert (e.g. the temperature). */
        double observedValue,

        /**
         * The limit in force at evaluation time -- band edge for a threshold
         * rule, or the computed mean +/- (sigma * stddev) for a statistical
         * rule. Copied onto the event so a historical alert stays
         * interpretable even if thresholds are retuned later.
         */
        double threshold,

        /** Cargo type at evaluation time, copied in from the registry join. */
        FleetVehicle.CargoType cargoType,

        Instant triggeredAt
) {
    public static final int CURRENT_SCHEMA_VERSION = 2;

    public enum RuleId {
        /** Temperature above the cargo type's band maximum. */
        TEMP_HIGH,
        /** Temperature below the cargo type's band minimum. */
        TEMP_LOW,
        /**
         * Reading deviates from this truck's own rolling baseline by more
         * than its refrigeration-condition-adjusted sigma multiplier.
         */
        STATISTICAL_DEVIATION,
        /**
         * Physically implausible reading (e.g. speed > 200 km/h). Indicates
         * a failing sensor, not a real event -- kept separate from the
         * other rules so it isn't mistaken for an actual cargo breach.
         */
        SENSOR_FAULT
    }

    public enum Severity {
        WARNING, CRITICAL
    }

    /** Which SensorReading field a STATISTICAL_DEVIATION alert was about. */
    public enum DeviatedField {
        TEMPERATURE, SPEED, BATTERY
    }
}