package tn.esprit.fleetpulse.streams;

import tn.esprit.fleetpulse.contract.Alert;

/**
 * One truck's rolling baseline across the three fields worth watching for
 * drift: temperature, speed, battery. Purely internal Kafka Streams state --
 * held in a state store, never published to a topic another service
 * depends on -- so it lives here in streams/, not in contract/.
 */
public record TruckBaseline(FieldStats temperature, FieldStats speed, FieldStats battery) {

    static final TruckBaseline EMPTY = new TruckBaseline(FieldStats.EMPTY, FieldStats.EMPTY, FieldStats.EMPTY);

    /** Smoothing factor for the EWMA update. Lower = slower to forget old readings. */
    static final double ALPHA = 0.1;

    /**
     * Minimum readings before this truck's baseline is trusted enough to
     * alert on. Below this, variance is too noisy (or still zero) to mean
     * anything -- a truck's first couple of readings shouldn't be able to
     * trigger a deviation against itself.
     */
    static final long WARMUP_READINGS = 5;

    boolean warmedUp() {
        return temperature.count() >= WARMUP_READINGS;
    }

    TruckBaseline update(double temp, double speedKmh, double batteryPercent) {
        return new TruckBaseline(
                temperature.update(ALPHA, temp),
                speed.update(ALPHA, speedKmh),
                battery.update(ALPHA, batteryPercent)
        );
    }

    /**
     * The single most-deviating field for this reading, by absolute
     * z-score, or null if none of the fields have enough spread yet to
     * produce a meaningful z-score. Reporting only the worst field (rather
     * than a combined score across all three) keeps the result mappable
     * onto Alert's single observedValue/threshold pair -- a real
     * measurement and a real boundary, not a synthetic composite number.
     */
    Deviation mostAnomalous(double temp, double speedKmh, double batteryPercent) {
        Deviation best = candidate(Alert.DeviatedField.TEMPERATURE, temp, temperature);
        best = maxAbs(best, candidate(Alert.DeviatedField.SPEED, speedKmh, speed));
        best = maxAbs(best, candidate(Alert.DeviatedField.BATTERY, batteryPercent, battery));
        return best;
    }

    private static Deviation candidate(Alert.DeviatedField field, double value, FieldStats stats) {
        if (stats.count() == 0 || stats.stddev() == 0.0) {
            return null;
        }
        return new Deviation(field, value, stats.zScore(value), stats.mean(), stats.stddev());
    }

    private static Deviation maxAbs(Deviation a, Deviation b) {
        if (a == null) return b;
        if (b == null) return a;
        return Math.abs(b.zScore()) > Math.abs(a.zScore()) ? b : a;
    }
}