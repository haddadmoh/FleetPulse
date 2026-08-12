package tn.esprit.fleetpulse.streams;

import tn.esprit.fleetpulse.contract.FleetVehicle;
import tn.esprit.fleetpulse.contract.SensorReading;

/**
 * Output of the sensor-readings/fleet-registry join: a reading paired with
 * the vehicle identity it belongs to. Internal to the Alert Evaluator
 * topology, never serialized to a topic -- it only ever travels in-process
 * between the join and AlertEvaluatorProcessor.
 */
record EnrichedReading(SensorReading reading, FleetVehicle vehicle) {
}