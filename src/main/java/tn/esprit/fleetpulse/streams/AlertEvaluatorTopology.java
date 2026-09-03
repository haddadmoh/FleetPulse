package tn.esprit.fleetpulse.streams;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.config.JsonSerdeFactory;
import tn.esprit.fleetpulse.contract.Alert;
import tn.esprit.fleetpulse.contract.FleetVehicle;
import tn.esprit.fleetpulse.contract.SensorReading;

/**
 * Alert Evaluator: registry join, then per-reading evaluation (fixed
 * thresholds, EWMA-baseline statistical deviation, suppression) delegated
 * to AlertEvaluatorProcessor -- a Processor API step wired into this DSL
 * topology via two registered state stores. Unlike a plain KStream
 * .filter() chain, the processor's state (per-truck baseline, per-rule
 * last-alert time) is durable: backed by an internal Kafka changelog topic
 * per store, so it survives an app restart and would shard correctly
 * across multiple instances, instead of resetting like the previous
 * in-memory ConcurrentHashMap did.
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

    public AlertEvaluatorTopology(StreamsBuilder streamsBuilder) {
        this.streamsBuilder = streamsBuilder;
    }

    @PostConstruct
    void buildTopology() {
        registerStateStores();

        var readingSerde = JsonSerdeFactory.forType(SensorReading.class);
        var vehicleSerde = JsonSerdeFactory.forType(FleetVehicle.class);
        var alertSerde = JsonSerdeFactory.forType(Alert.class);

        KStream<String, SensorReading> readings = streamsBuilder.stream(
                sensorReadingsTopic, Consumed.with(Serdes.String(), readingSerde));

        KTable<String, FleetVehicle> registry = streamsBuilder.table(
                fleetRegistryTopic, Consumed.with(Serdes.String(), vehicleSerde));

        KStream<String, Alert> alerts = readings
                .join(registry, EnrichedReading::new)
                .process(() -> new AlertEvaluatorProcessor
                                (suppressionWindowSeconds),
                        AlertEvaluatorProcessor.BASELINE_STORE, AlertEvaluatorProcessor.SUPPRESSION_STORE,
                        AlertEvaluatorProcessor.ANOMALY_MODEL_STORE);

        alerts.to(alertsTopic, Produced.with(Serdes.String(), alertSerde));
    }

    private void registerStateStores() {
        StoreBuilder<KeyValueStore<String, TruckBaseline>> baselineStore = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(AlertEvaluatorProcessor.BASELINE_STORE),
                Serdes.String(),
                JsonSerdeFactory.forType(TruckBaseline.class));

        StoreBuilder<KeyValueStore<String, Long>> suppressionStore = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(AlertEvaluatorProcessor.SUPPRESSION_STORE),
                Serdes.String(),
                Serdes.Long());

        // Only the rolling buffer + retrain countdown are persisted here, not
        // the IsolationForest itself -- see TruckAnomalyModel's class javadoc
        // for why.
        StoreBuilder<KeyValueStore<String, TruckAnomalyModel.TruckAnomalyModelState>> anomalyModelStore =
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(AlertEvaluatorProcessor.ANOMALY_MODEL_STORE),
                        Serdes.String(),
                        JsonSerdeFactory.forType(TruckAnomalyModel.TruckAnomalyModelState.class));

        streamsBuilder.addStateStore(baselineStore);
        streamsBuilder.addStateStore(suppressionStore);
        streamsBuilder.addStateStore(anomalyModelStore);
    }
}