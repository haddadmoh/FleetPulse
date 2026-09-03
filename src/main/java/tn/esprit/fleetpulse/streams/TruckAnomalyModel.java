package tn.esprit.fleetpulse.streams;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Random;

/**
 * Per-truck anomaly model: a rolling buffer of that truck's last
 * BUFFER_CAPACITY real [temperature, speed, battery] readings, plus an
 * IsolationForest retrained periodically from that buffer so the model
 * tracks the truck's *current* normal instead of freezing at whatever it
 * first saw. One instance exists per truck, keyed in Kafka Streams'
 * anomaly-model-store (see AlertEvaluatorProcessor) -- but only
 * {@link #toState()}/{@link #fromState} round-trip through that store,
 * not this class directly. The forest is deliberately left out of what's
 * persisted: it's a recursive tree of private, getter-less Node objects
 * with no natural JSON shape, and re-deriving it from the (persisted)
 * buffer after a restart costs at most one retrain cycle -- the same
 * kind of warm-up gap TruckBaseline.WARMUP_READINGS already accepts as
 * normal, not a new category of risk.
 *
 * Unsupervised, learns from real observed readings -- see
 * ARCHITECTURE.md's "Known deliberate constraints" (2026-08-27 note) for
 * why this doesn't run into the project's no-trained-model rule the way a
 * supervised classifier trained on invented failure labels would have.
 */
public class TruckAnomalyModel {

    private static final int BUFFER_CAPACITY = 60;
    private static final int RETRAIN_INTERVAL = 20;

    private final Deque<IsolationTree.Point> buffer = new ArrayDeque<>(BUFFER_CAPACITY);
    private int readingsSinceRetrain = 0;

    private IsolationForest forest;
    private double anomalyThreshold;

    /** What actually gets persisted to anomaly-model-store -- see the class javadoc for why the forest isn't included. */
    public record TruckAnomalyModelState(List<IsolationTree.Point> buffer, int readingsSinceRetrain) {
    }

    public TruckAnomalyModelState toState() {
        return new TruckAnomalyModelState(new ArrayList<>(buffer), readingsSinceRetrain);
    }

    /** Rehydrates the buffer and retrain countdown; forest starts null, exactly like a brand-new truck's model. */
    public static TruckAnomalyModel fromState(TruckAnomalyModelState state) {
        TruckAnomalyModel model = new TruckAnomalyModel();
        model.buffer.addAll(state.buffer());
        model.readingsSinceRetrain = state.readingsSinceRetrain();
        return model;
    }

    /**
     * Records a new real reading. Oldest reading is dropped once the
     * buffer exceeds BUFFER_CAPACITY, so a retrain always trains on the
     * truck's most recent window, not its entire history.
     */
    public void observe(IsolationTree.Point point) {
        buffer.addLast(point);
        if (buffer.size() > BUFFER_CAPACITY) {
            buffer.removeFirst();
        }
        readingsSinceRetrain++;
    }

    /**
     * True once there's enough data for a meaningful forest (a full
     * buffer) AND RETRAIN_INTERVAL readings have arrived since the last
     * retrain (or since construction, if never retrained yet). Buffer
     * fills for the first time well before the counter reaches 20, so in
     * practice the first retrain fires as soon as the buffer is full, and
     * every RETRAIN_INTERVAL readings after that.
     */
    public boolean isDueForRetrain() {
        return buffer.size() >= BUFFER_CAPACITY && readingsSinceRetrain >= RETRAIN_INTERVAL;
    }

    /**
     * Rebuilds the forest from the current buffer contents and resets the
     * retrain countdown. Call only when {@link #isDueForRetrain()} is true.
     */
    public void retrain(Random random) {
        List<IsolationTree.Point> data = new ArrayList<>(buffer);
        forest = IsolationForest.build(data, random);
        anomalyThreshold = forest.percentileThreshold(data, 90.0);
        readingsSinceRetrain = 0;
    }

    public boolean hasModel() {
        return forest != null;
    }

    public int bufferSize() {
        return buffer.size();
    }

    public int readingsSinceRetrain() {
        return readingsSinceRetrain;
    }

    public double score(IsolationTree.Point point) {
        return forest.score(point);
    }

    public double anomalyScore(IsolationTree.Point point) {
        return forest.normalizedAnomalyScore(point);
    }

    public double anomalyThreshold() {
        return anomalyThreshold;
    }

    public boolean isAnomalous(IsolationTree.Point point) {
        return anomalyScore(point) > anomalyThreshold;
    }

    /**
     * Stage 3 sanity check: feed one truck a sequence that changes over
     * time the way a real delivery run would (battery draining, ambient
     * temperature drifting, speed varying by route segment) -- not
     * independent fake points like Stage 2 -- and confirm the buffer
     * stays capped at 60 and retraining fires exactly every 20 readings
     * once it's full, by checking actual firing points against the
     * predictable expected ones.
     */
    public static void main(String[] args) {
        Random random = new Random(42);
        TruckAnomalyModel model = new TruckAnomalyModel();

        int readingCount = 140;
        List<Integer> expectedRetrains = new ArrayList<>();
        for (int i = BUFFER_CAPACITY; i <= readingCount; i += RETRAIN_INTERVAL) {
            expectedRetrains.add(i);
        }
        List<Integer> actualRetrains = new ArrayList<>();

        System.out.println("Simulating " + readingCount + " sequential readings for one truck:");
        for (int i = 1; i <= readingCount; i++) {
            IsolationTree.Point point = simulateReading(i, random);
            model.observe(point);

            if (model.bufferSize() > BUFFER_CAPACITY) {
                System.out.println("  FAIL: buffer exceeded capacity at reading " + i
                        + " (size=" + model.bufferSize() + ")");
            }

            if (model.isDueForRetrain()) {
                model.retrain(random);
                actualRetrains.add(i);
                System.out.printf(Locale.ROOT,
                        "  retrain #%d at reading %d -- buffer temp range [%.2f, %.2f], "
                                + "battery range [%.2f, %.2f], threshold=%.3f%n",
                        actualRetrains.size(), i,
                        model.buffer.stream().mapToDouble(IsolationTree.Point::temperature).min().orElseThrow(),
                        model.buffer.stream().mapToDouble(IsolationTree.Point::temperature).max().orElseThrow(),
                        model.buffer.stream().mapToDouble(IsolationTree.Point::batteryPercent).min().orElseThrow(),
                        model.buffer.stream().mapToDouble(IsolationTree.Point::batteryPercent).max().orElseThrow(),
                        model.anomalyThreshold);
            }
        }

        System.out.println();
        System.out.println("Expected retrain points: " + expectedRetrains);
        System.out.println("Actual retrain points:   " + actualRetrains);
        System.out.println(expectedRetrains.equals(actualRetrains)
                ? "PASS: retrain timing matched exactly."
                : "FAIL: retrain timing did not match.");

        System.out.println("Final buffer size: " + model.bufferSize()
                + " (expected " + BUFFER_CAPACITY + ")");
        System.out.println(model.bufferSize() == BUFFER_CAPACITY
                ? "PASS: buffer capped correctly."
                : "FAIL: buffer size wrong.");

        System.out.println();
        System.out.println("Stage 4 persistence round-trip (state store restart simulation):");
        TruckAnomalyModelState state = model.toState();
        TruckAnomalyModel rehydrated = TruckAnomalyModel.fromState(state);
        System.out.println("  rehydrated buffer size: " + rehydrated.bufferSize()
                + " (expected " + model.bufferSize() + ")");
        System.out.println("  rehydrated readingsSinceRetrain: " + rehydrated.readingsSinceRetrain()
                + " (expected " + model.readingsSinceRetrain() + ")");
        System.out.println("  rehydrated hasModel(): " + rehydrated.hasModel() + " (expected false -- forest not persisted)");

        // The simulation above happened to stop right at reading 140, itself
        // a retrain point -- so the persisted counter is 0, the WORST-case
        // restart timing (counter can be anywhere from 0 to RETRAIN_INTERVAL
        // - 1 depending on exactly when a restart lands in the cycle). This
        // deliberately exercises that worst case: confirm it does NOT retrain
        // immediately, but DOES within RETRAIN_INTERVAL more readings -- the
        // real bound on the "self-heals" claim, not an unconditional one.
        boolean dueBeforeInterval = false;
        int readingsUntilDue = -1;
        for (int i = 1; i <= RETRAIN_INTERVAL; i++) {
            rehydrated.observe(simulateReading(readingCount + i, random));
            if (rehydrated.isDueForRetrain()) {
                readingsUntilDue = i;
                break;
            }
        }
        System.out.println("  readings needed post-restart before due-for-retrain: " + readingsUntilDue
                + " (expected " + RETRAIN_INTERVAL + ", the worst case since the counter had just reset to 0)");
        if (readingsUntilDue > 0) {
            rehydrated.retrain(random);
            dueBeforeInterval = true;
        }
        System.out.println("  hasModel() after that retrain: " + rehydrated.hasModel() + " (expected true)");

        boolean roundTripOk = rehydrated.bufferSize() == BUFFER_CAPACITY
                && !state.buffer().isEmpty()
                && readingsUntilDue == RETRAIN_INTERVAL
                && dueBeforeInterval
                && rehydrated.hasModel();
        System.out.println(roundTripOk
                ? "PASS: persisted state round-trips and self-heals within one retrain interval, worst case included."
                : "FAIL: persistence round-trip did not behave as expected.");
    }

    /**
     * A single truck's telemetry evolving over a delivery run: battery
     * drains steadily, ambient temperature drifts warmer through the day,
     * speed alternates between city and highway segments -- all real
     * trends a static one-shot model would go stale against, which is
     * the whole reason Stage 3 retrains periodically instead of fitting
     * once.
     */
    private static IsolationTree.Point simulateReading(int index, Random random) {
        double battery = 95.0 - (index * 0.5) + random.nextGaussian() * 1.0;
        double temperature = 3.0 + (index / 20.0) + random.nextGaussian() * 0.3;
        boolean highwaySegment = (index / 15) % 2 == 0;
        double speed = (highwaySegment ? 95.0 : 45.0) + random.nextGaussian() * 5.0;
        return new IsolationTree.Point(temperature, speed, battery);
    }
}
