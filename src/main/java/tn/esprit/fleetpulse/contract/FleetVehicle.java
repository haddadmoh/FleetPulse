package tn.esprit.fleetpulse.contract;

/**
 * Published to fleet-registry, a compacted topic holding one current record
 * per truck. Compacted (not time-retained) because this is state, not
 * history: the topic keeps only the latest record per truckId, forever.
 *
 * This is what the Alert Evaluator joins against every sensor-readings
 * record, so a threshold decision knows which truck it's actually looking at.
 */
public record FleetVehicle(
        int schemaVersion,

        /** Message key. Must match truckId in SensorReading for the join to work. */
        String truckId,

        /** Determines which temperature band applies (see AlertThresholds). */
        CargoType cargoType,

        /**
         * How reliable this truck's refrigeration unit is. Feeds into how
         * sensitive anomaly detection should be for this specific truck --
         * an aging unit drifts more, so we want to flag it sooner, not
         * apply the same tolerance as a healthy unit.
         */
        RefrigerationCondition refrigerationCondition
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public enum CargoType {
        FROZEN, CHILLED, AMBIENT, MEDICINE
    }

    public enum RefrigerationCondition {
        OLD, STANDARD, EXCELLENT
    }
}