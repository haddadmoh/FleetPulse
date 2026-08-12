package tn.esprit.fleetpulse.streams;

import tn.esprit.fleetpulse.contract.Alert;

/**
 * One field's observed value compared against its own baseline at the
 * moment a reading was evaluated. "boundary" is the value the field would
 * have needed to stay under/over to not cross a given sigma multiplier --
 * copied onto the resulting Alert so a past alert stays interpretable even
 * if the baseline (or the sigma multiplier) has moved on by the time
 * someone reads it back.
 */
record Deviation(Alert.DeviatedField field, double observedValue, double zScore, double mean, double stddev) {

    double boundary(double sigma) {
        return mean + Math.signum(zScore) * sigma * stddev;
    }
}
