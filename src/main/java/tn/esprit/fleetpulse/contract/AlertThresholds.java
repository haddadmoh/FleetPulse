package tn.esprit.fleetpulse.contract;

import tn.esprit.fleetpulse.contract.FleetVehicle.CargoType;
import tn.esprit.fleetpulse.contract.FleetVehicle.RefrigerationCondition;

/**
 * Temperature bands per cargo type, and the anomaly sensitivity adjustment
 * per refrigeration condition. Kept in one place, deliberately, rather than
 * scattered as magic numbers -- these are the numbers a reviewer or a
 * supervisor will actually ask about, so they should be easy to find and
 * easy to justify.
 */
public final class AlertThresholds {

    private AlertThresholds() {
    }

    public record TemperatureBand(double min, double max) {
    }

    public static TemperatureBand bandFor(CargoType cargoType) {
        return switch (cargoType) {
            case FROZEN -> new TemperatureBand(-25.0, -15.0);
            case CHILLED -> new TemperatureBand(0.0, 8.0);
            case MEDICINE -> new TemperatureBand(2.0, 8.0); // stricter than general chilled
            case AMBIENT -> new TemperatureBand(2.0, 25.0);
        };
    }

    /**
     * How many standard deviations from a truck's own rolling baseline
     * count as anomalous. Lower means more sensitive -- an old
     * refrigeration unit is expected to drift more, so we want to catch
     * that drift earlier rather than waiting for a hard threshold breach.
     */
    public static double sigmaMultiplierFor(RefrigerationCondition condition) {
        return switch (condition) {
            case OLD -> 2.5;
            case STANDARD -> 3.0;
            case EXCELLENT -> 3.5;
        };
    }
}