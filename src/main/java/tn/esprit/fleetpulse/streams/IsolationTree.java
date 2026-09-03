package tn.esprit.fleetpulse.streams;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * One tree in an IsolationForest. Built by repeatedly picking a random
 * field (temperature/speed/battery) and a random split value within that
 * field's current min/max, recursing until a node can't usefully split
 * further (one point left, or capped by maxDepth). Anomalies isolate in
 * fewer splits than normal points, since they sit apart from the dense
 * region most random splits fall inside -- that's the whole mechanism.
 */
public class IsolationTree {

    public record Point(double temperature, double speedKmh, double batteryPercent) {
        double field(int index) {
            return switch (index) {
                case 0 -> temperature;
                case 1 -> speedKmh;
                case 2 -> batteryPercent;
                default -> throw new IllegalArgumentException("field index " + index);
            };
        }
    }

    private static final int FIELD_COUNT = 3;

    private final Node root;

    private IsolationTree(Node root) {
        this.root = root;
    }

    public static IsolationTree build(List<Point> sample, Random random) {
        int maxDepth = (int) Math.ceil(Math.log(Math.max(sample.size(), 2)) / Math.log(2));
        return new IsolationTree(buildNode(sample, 0, maxDepth, random));
    }

    private static Node buildNode(List<Point> points, int depth, int maxDepth, Random random) {
        if (points.size() <= 1 || depth >= maxDepth) {
            return Node.leaf(points.size());
        }

        int field = random.nextInt(FIELD_COUNT);
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        for (Point point : points) {
            double value = point.field(field);
            min = Math.min(min, value);
            max = Math.max(max, value);
        }
        if (min == max) {
            // Every point is identical on this field -- no split can separate
            // them, so this node is as isolated as it's going to get.
            return Node.leaf(points.size());
        }

        double splitValue = min + random.nextDouble() * (max - min);
        List<Point> left = new ArrayList<>();
        List<Point> right = new ArrayList<>();
        for (Point point : points) {
            if (point.field(field) < splitValue) {
                left.add(point);
            } else {
                right.add(point);
            }
        }

        return Node.internal(field, splitValue,
                buildNode(left, depth + 1, maxDepth, random),
                buildNode(right, depth + 1, maxDepth, random));
    }

    /**
     * Path length to isolate `point`: edges walked from the root to the leaf
     * it lands in. A leaf that still holds more than one point (construction
     * was cut off by maxDepth before fully isolating everything) adds
     * {@link #averagePathLengthCorrection}, the estimated extra depth an
     * unbuilt subtree over that many points would have added -- otherwise
     * the depth cap would artificially shorten every score by the same
     * amount, regardless of how isolated the point actually is.
     */
    public double pathLength(Point point) {
        Node node = root;
        int depth = 0;
        while (!node.leaf) {
            depth++;
            node = point.field(node.field) < node.splitValue ? node.left : node.right;
        }
        return depth + averagePathLengthCorrection(node.size);
    }

    /**
     * c(n): average path length of an unsuccessful search in a binary search
     * tree over n points -- the standard Isolation Forest correction term.
     * c(0) = c(1) = 0: a single point (or none) needs no further splitting
     * to already be isolated.
     */
    static double averagePathLengthCorrection(int n) {
        if (n <= 1) {
            return 0.0;
        }
        double harmonic = 0.0;
        for (int i = 1; i < n; i++) {
            harmonic += 1.0 / i;
        }
        return 2 * harmonic - (2.0 * (n - 1) / n);
    }

    private static final class Node {
        final boolean leaf;
        final int size;
        final int field;
        final double splitValue;
        final Node left;
        final Node right;

        private Node(boolean leaf, int size, int field, double splitValue, Node left, Node right) {
            this.leaf = leaf;
            this.size = size;
            this.field = field;
            this.splitValue = splitValue;
            this.left = left;
            this.right = right;
        }

        static Node leaf(int size) {
            return new Node(true, size, -1, Double.NaN, null, null);
        }

        static Node internal(int field, double splitValue, Node left, Node right) {
            return new Node(false, -1, field, splitValue, left, right);
        }
    }
}
