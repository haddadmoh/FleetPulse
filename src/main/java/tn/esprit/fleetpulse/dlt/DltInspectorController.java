package tn.esprit.fleetpulse.dlt;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Inspect-only, most-recent-first. Deliberately no replay endpoint: a
 * message that failed to deserialize will fail identically if republished
 * byte-for-byte, so fixing and resending is a manual, out-of-band action,
 * not something this endpoint automates.
 *
 * Test with: curl.exe "http://localhost:8081/dlt/sensor-readings"
 */
@RestController
public class DltInspectorController {

    private final DltInspectorConsumer inspector;

    public DltInspectorController(DltInspectorConsumer inspector) {
        this.inspector = inspector;
    }

    @GetMapping("/dlt/sensor-readings")
    public List<DltEntry> list() {
        return inspector.recent();
    }
}
