package tn.esprit.fleetpulse.streams;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import tn.esprit.fleetpulse.contract.Alert;
import tn.esprit.fleetpulse.contract.AlertThresholds;
import tn.esprit.fleetpulse.contract.FleetVehicle;
import tn.esprit.fleetpulse.contract.SensorReading;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

/**
 * Per-reading alert evaluation, in priority order:
 *   1. Sensor fault (physically implausible reading) -- baseline is NOT
 *      updated, so a broken sensor never corrupts what "normal" means.
 *   2. Fixed threshold breach (temperature outside the cargo type's band).
 *   3. Statistical deviation -- only checked if neither of the above fired,
 *      since a hard breach is already the stronger signal. Compares every
 *      field (temperature, speed, battery) against this truck's own EWMA
 *      baseline (see TruckBaseline) and reports whichever field deviated
 *      most.
 *   4. Multivariate anomaly -- only checked if none of the above fired.
 *      Feeds the reading to this truck's TruckAnomalyModel (IsolationForest
 *      over temperature/speed/battery jointly, see that class) and flags it
 *      if the model scores it above its own trained threshold. Catches
 *      combinations that are individually unremarkable but jointly unusual,
 *      which the per-field checks above structurally can't see -- and, by
 *      only running on readings that already passed those checks, only ever
 *      learns "normal" from readings not already known-anomalous some
 *      cheaper way.
 * The baseline, the suppression window, and the anomaly model are all held
 * in Kafka Streams state stores, not in-process memory -- correct across
 * app restarts and, if this ever scales to multiple instances, across those
 * too, since Streams shards a store's keys the same way it shards the input
 * topics.
 */
public class AlertEvaluatorProcessor implements Processor<String, EnrichedReading, String, Alert> {

    static final String BASELINE_STORE = "truck-baseline-store";
    static final String SUPPRESSION_STORE = "alert-suppression-store";
    static final String ANOMALY_MODEL_STORE = "anomaly-model-store";

    /** A statistical alert this much past the sigma line is CRITICAL, not WARNING. */
    private static final double CRITICAL_SIGMA_MULTIPLIER = 1.5;

    private final long suppressionWindowSeconds;
    private final Random random = new Random();

    private ProcessorContext<String, Alert> context;
    private KeyValueStore<String, TruckBaseline> baselineStore;
    private KeyValueStore<String, Long> suppressionStore;
    private KeyValueStore<String, TruckAnomalyModel.TruckAnomalyModelState> anomalyModelStore;

    AlertEvaluatorProcessor(long suppressionWindowSeconds) {
        this.suppressionWindowSeconds = suppressionWindowSeconds;
    }

    @Override
    public void init(ProcessorContext<String, Alert> context) {
        this.context = context;
        this.baselineStore = context.getStateStore(BASELINE_STORE);
        this.suppressionStore = context.getStateStore(SUPPRESSION_STORE);
        this.anomalyModelStore = context.getStateStore(ANOMALY_MODEL_STORE);
    }

    @Override
    public void process(Record<String, EnrichedReading> record) {
        SensorReading reading = record.value().reading();
        FleetVehicle vehicle = record.value().vehicle();

        Alert alert = evaluate(reading, vehicle);
        if (alert != null && shouldPublish(alert)) {
            context.forward(record.withValue(alert));
        }
    }

    private Alert evaluate(SensorReading reading, FleetVehicle vehicle) {
        if (isSensorFault(reading)) {
            return buildAlert(reading, vehicle, Alert.RuleId.SENSOR_FAULT, null, Alert.Severity.CRITICAL,
                    reading.temperatureCelsius(), 0.0);
        }

        Alert thresholdAlert = evaluateThreshold(reading, vehicle);
        // Statistical deviation is only worth computing if the stronger
        // threshold signal didn't already fire -- its result would just be
        // discarded below otherwise.
        Alert statisticalAlert = thresholdAlert == null ? evaluateStatistical(reading, vehicle) : null;

        // Every non-faulty reading feeds the baseline, breach or not -- a
        // sustained real change in a truck's conditions should still
        // become its new "normal" over time, not be excluded forever.
        updateBaseline(reading);

        if (thresholdAlert != null) {
            return thresholdAlert;
        }
        if (statisticalAlert != null) {
            return statisticalAlert;
        }
        // Unlike updateBaseline above, the anomaly model only observes
        // readings that reach this point -- already confirmed unremarkable
        // by the cheaper checks -- so it never learns "normal" from a
        // reading that's already known-anomalous some other way.
        return evaluateMultivariateAnomaly(reading, vehicle);
    }

    private boolean isSensorFault(SensorReading reading) {
        return reading.speedKmh() > 200
                || reading.temperatureCelsius() < -40
                || reading.temperatureCelsius() > 60;
    }

    private Alert evaluateThreshold(SensorReading reading, FleetVehicle vehicle) {
        AlertThresholds.TemperatureBand band = AlertThresholds.bandFor(vehicle.cargoType());
        double temp = reading.temperatureCelsius();

        if (temp > band.max()) {
            return buildAlert(reading, vehicle, Alert.RuleId.TEMP_HIGH, null, Alert.Severity.CRITICAL, temp, band.max());
        }
        if (temp < band.min()) {
            return buildAlert(reading, vehicle, Alert.RuleId.TEMP_LOW, null, Alert.Severity.WARNING, temp, band.min());
        }
        return null;
    }

    private Alert evaluateStatistical(SensorReading reading, FleetVehicle vehicle) {
        TruckBaseline baseline = baselineStore.get(reading.truckId());
        if (baseline == null || !baseline.warmedUp()) {
            return null;
        }

        Deviation worst = baseline.mostAnomalous(
                reading.temperatureCelsius(), reading.speedKmh(), reading.batteryPercent());
        if (worst == null) {
            return null;
        }

        double sigma = AlertThresholds.sigmaMultiplierFor(vehicle.refrigerationCondition());
        double absZ = Math.abs(worst.zScore());
        if (absZ < sigma) {
            return null;
        }

        Alert.Severity severity = absZ >= sigma * CRITICAL_SIGMA_MULTIPLIER
                ? Alert.Severity.CRITICAL
                : Alert.Severity.WARNING;

        return buildAlert(reading, vehicle, Alert.RuleId.STATISTICAL_DEVIATION, worst.field(), severity,
                worst.observedValue(), worst.boundary(sigma));
    }

    private void updateBaseline(SensorReading reading) {
        String key = reading.truckId();
        TruckBaseline current = baselineStore.get(key);
        if (current == null) {
            current = TruckBaseline.EMPTY;
        }
        baselineStore.put(key, current.update(
                reading.temperatureCelsius(), reading.speedKmh(), reading.batteryPercent()));
    }

    /**
     * Loads this truck's anomaly model, observes the current reading,
     * retrains if due, and flags the reading if it scores above the
     * model's own threshold -- then persists the updated state regardless
     * of whether an alert fired, since observe() always advances the
     * buffer and retrain countdown either way.
     */
    private Alert evaluateMultivariateAnomaly(SensorReading reading, FleetVehicle vehicle) {
        String key = reading.truckId();
        TruckAnomalyModel.TruckAnomalyModelState state = anomalyModelStore.get(key);
        TruckAnomalyModel model = state == null ? new TruckAnomalyModel() : TruckAnomalyModel.fromState(state);

        IsolationTree.Point point = new IsolationTree.Point(
                reading.temperatureCelsius(), reading.speedKmh(), reading.batteryPercent());
        model.observe(point);
        if (model.isDueForRetrain()) {
            model.retrain(random);
        }

        Alert alert = null;
        if (model.hasModel() && model.isAnomalous(point)) {
            alert = buildAlert(reading, vehicle, Alert.RuleId.MULTIVARIATE_ANOMALY, null, Alert.Severity.WARNING,
                    model.anomalyScore(point), model.anomalyThreshold());
        }

        anomalyModelStore.put(key, model.toState());
        return alert;
    }

    /**
     * True if enough time has passed since the last published alert of this
     * exact (truckId, ruleId, deviatedField) combination. Also records this
     * alert as "just published" when it returns true, so the next check
     * sees the updated time. deviatedField is included so an unrelated
     * field's deviation (e.g. speed) can't suppress a later, more serious
     * one (e.g. temperature) on the same truck and rule.
     */
    private boolean shouldPublish(Alert alert) {
        String key = alert.truckId() + ":" + alert.ruleId() + ":" + alert.deviatedField();
        long now = alert.triggeredAt().toEpochMilli();
        Long last = suppressionStore.get(key);

        if (last != null && (now - last) < suppressionWindowSeconds * 1000) {
            return false; // still within the suppression window, drop it
        }

        suppressionStore.put(key, now);
        return true;
    }

    private Alert buildAlert(SensorReading reading, FleetVehicle vehicle,
                              Alert.RuleId ruleId, Alert.DeviatedField deviatedField, Alert.Severity severity,
                              double observedValue, double threshold) {
        return new Alert(
                Alert.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID().toString(),
                reading.eventId(),
                reading.truckId(),
                ruleId,
                deviatedField,
                severity,
                observedValue,
                threshold,
                vehicle.cargoType(),
                Instant.now()
        );
    }

    @Override
    public void close() {
    }
}