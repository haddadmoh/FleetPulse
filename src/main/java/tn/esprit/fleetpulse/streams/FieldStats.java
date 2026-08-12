package tn.esprit.fleetpulse.streams;

/**
 * Exponentially-weighted running mean/variance for one numeric field of one
 * truck's readings. This is the statistical core of FleetPulse's anomaly
 * detection: each truck learns its own "normal" online, with no training
 * data and no model file. Recent readings count more than old ones (alpha),
 * so the baseline drifts with legitimate long-term change (route, season)
 * instead of freezing at whatever the truck looked like on day one.
 */
public record FieldStats(double mean, double variance, long count) {

    static final FieldStats EMPTY = new FieldStats(0.0, 0.0, 0);

    /** Standard exponential moving mean/variance update (Finch, 2009). */
    FieldStats update(double alpha, double x) {
        if (count == 0) {
            return new FieldStats(x, 0.0, 1);
        }
        double diff = x - mean;
        double incr = alpha * diff;
        double newMean = mean + incr;
        double newVariance = (1 - alpha) * (variance + diff * incr);
        return new FieldStats(newMean, newVariance, count + 1);
    }

    double stddev() {
        return Math.sqrt(variance);
    }

    /** How many standard deviations x is from this baseline's mean. */
    double zScore(double x) {
        double sd = stddev();
        return sd == 0.0 ? 0.0 : (x - mean) / sd;
    }
}
