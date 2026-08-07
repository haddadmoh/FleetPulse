package tn.esprit.fleetpulse.streams;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.config.JsonSerdeFactory;
import tn.esprit.fleetpulse.contract.Alert;
import tn.esprit.fleetpulse.contract.AlertThresholds;
import tn.esprit.fleetpulse.contract.FleetVehicle;
import tn.esprit.fleetpulse.contract.SensorReading;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Alert Evaluator: registry join, threshold rules, and alert suppression.
 *
 * Suppression note: the map below is a simple in-memory guard, not a real
 * Kafka Streams state store. It stops the obvious flood -- one alert per
 * breach window instead of one per reading -- but it has two known
 * limitations, stated plainly rather than hidden: it resets on app
 * restart (a truck already breaching will re-alert once after a restart),
 * and it would not be correct if this app ever ran as multiple instances
 * (each instance would have its own map, unaware of the others). Both are
 * fixed by moving this to a proper state store, which is the same
 * mechanism the rolling statistical baseline will need -- a reasonable
 * next step, not done here to keep this change small and checkable.
 */
@Component
public class AlertEvaluatorTopology {

    private final StreamsBuilder streamsBuilder;

    @Value("${app.kafka.topic}")
    private String sensorReadingsTopic;

    @Value("${app.kafka.registry-topic}")
    private String fleetRegistryTopic;

    @Value("${app.kafka.alerts-topic}")
    private String alertsTopic;

    @Value("${app.alerts.suppression-window-seconds:120}")
    private long suppressionWindowSeconds;

    // Keyed by "truckId:ruleId" -> last time an alert of that type was
    // actually published for that truck. See class-level note on limits.
    private final ConcurrentHashMap<String, Instant> lastAlertAt = new ConcurrentHashMap<>();

    public AlertEvaluatorTopology(StreamsBuilder streamsBuilder) {
        this.streamsBuilder = streamsBuilder;
    }

    @PostConstruct
    void buildTopology() {
        var readingSerde = JsonSerdeFactory.forType(SensorReading.class);
        var vehicleSerde = JsonSerdeFactory.forType(FleetVehicle.class);
        var alertSerde = JsonSerdeFactory.forType(Alert.class);

        KStream<String, SensorReading> readings = streamsBuilder.stream(
                sensorReadingsTopic, Consumed.with(Serdes.String(), readingSerde));

        KTable<String, FleetVehicle> registry = streamsBuilder.table(
                fleetRegistryTopic, Consumed.with(Serdes.String(), vehicleSerde));

        KStream<String, Alert> alerts = readings
                .join(registry, this::evaluate)
                .filter((truckId, alert) -> alert != null)
                .filter((truckId, alert) -> shouldPublish(alert));

        alerts.to(alertsTopic, Produced.with(Serdes.String(), alertSerde));
    }

    /**
     * True if enough time has passed since the last published alert of this
     * exact (truckId, ruleId) combination. Also records this alert as "just
     * published" when it returns true, so the next check sees the updated time.
     */
    private boolean shouldPublish(Alert alert) {
        String key = alert.truckId() + ":" + alert.ruleId();
        Instant now = alert.triggeredAt();
        Instant last = lastAlertAt.get(key);

        if (last != null && Duration.between(last, now).getSeconds() < suppressionWindowSeconds) {
            return false; // still within the suppression window, drop it
        }

        lastAlertAt.put(key, now);
        return true;
    }

    private Alert evaluate(SensorReading reading, FleetVehicle vehicle) {
        if (reading.speedKmh() > 200 || reading.temperatureCelsius() < -40 || reading.temperatureCelsius() > 60) {
            return buildAlert(reading, vehicle, Alert.RuleId.SENSOR_FAULT, Alert.Severity.CRITICAL,
                    reading.temperatureCelsius(), 0.0);
        }

        AlertThresholds.TemperatureBand band = AlertThresholds.bandFor(vehicle.cargoType());
        double temp = reading.temperatureCelsius();

        if (temp > band.max()) {
            return buildAlert(reading, vehicle, Alert.RuleId.TEMP_HIGH, Alert.Severity.CRITICAL,
                    temp, band.max());
        }
        if (temp < band.min()) {
            return buildAlert(reading, vehicle, Alert.RuleId.TEMP_LOW, Alert.Severity.WARNING,
                    temp, band.min());
        }

        return null;
    }

    private Alert buildAlert(SensorReading reading, FleetVehicle vehicle,
                             Alert.RuleId ruleId, Alert.Severity severity,
                             double observedValue, double threshold) {
        return new Alert(
                Alert.CURRENT_SCHEMA_VERSION,
                UUID.randomUUID().toString(),
                reading.eventId(),
                reading.truckId(),
                ruleId,
                severity,
                observedValue,
                threshold,
                vehicle.cargoType(),
                Instant.now()
        );
    }
}