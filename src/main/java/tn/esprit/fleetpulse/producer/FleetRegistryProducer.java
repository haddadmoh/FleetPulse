package tn.esprit.fleetpulse.producer;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tn.esprit.fleetpulse.contract.FleetVehicle;

import java.util.List;

import static tn.esprit.fleetpulse.contract.FleetVehicle.CargoType.*;
import static tn.esprit.fleetpulse.contract.FleetVehicle.RefrigerationCondition.*;

/**
 * Publishes one FleetVehicle record per truck to fleet-registry, once at
 * startup. This is the "identity" data the Alert Evaluator will join
 * against every incoming reading -- see FleetVehicle and AlertThresholds.
 *
 * Unlike TelemetrySimulator, this does NOT run on a schedule. Identity
 * data changes rarely (a truck's cargo assignment, its unit condition) --
 * publishing it once at startup is enough for now. A future addition
 * could expose an endpoint to update one truck's record if its
 * assignment changes mid-run.
 */
@Component
public class FleetRegistryProducer {

    private final KafkaTemplate<String, FleetVehicle> registryKafkaTemplate;

    @Value("${app.kafka.registry-topic}")
    private String topic;

    // truckId -> (cargoType, refrigerationCondition). A deliberate mix so a
    // demo can show every cargo type and every sensitivity level, including
    // the same cargo type under different refrigeration conditions
    // (truck-1 vs truck-4, truck-2 vs truck-8), which is the actual point
    // of this identity-aware design.
    private static final List<FleetVehicle> FLEET = List.of(
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-1", FROZEN, OLD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-2", MEDICINE, EXCELLENT),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-3", CHILLED, STANDARD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-4", FROZEN, STANDARD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-5", AMBIENT, STANDARD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-6", CHILLED, OLD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-7", MEDICINE, STANDARD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-8", FROZEN, EXCELLENT),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-9", AMBIENT, OLD),
            new FleetVehicle(FleetVehicle.CURRENT_SCHEMA_VERSION, "truck-10", CHILLED, EXCELLENT)
    );

    public FleetRegistryProducer(KafkaTemplate<String, FleetVehicle> registryKafkaTemplate) {
        this.registryKafkaTemplate = registryKafkaTemplate;
    }

    @PostConstruct
    void publishFleet() {
        for (FleetVehicle vehicle : FLEET) {
            // Keyed by truckId, same as SensorReading -- this is what lets
            // the Alert Evaluator's join match a reading to the right
            // truck's identity record.
            registryKafkaTemplate.send(topic, vehicle.truckId(), vehicle);
        }
        System.out.println("Published " + FLEET.size() + " fleet registry records");
    }
}