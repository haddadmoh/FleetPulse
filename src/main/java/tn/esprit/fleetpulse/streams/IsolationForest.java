package tn.esprit.fleetpulse.streams;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * An ensemble of IsolationTrees, each built from a random subsample of the
 * training data. Scoring a point averages its path length across every
 * tree -- shorter average path means more anomalous, since an outlier gets
 * separated from the rest of the data after just a few random splits,
 * while a point in a dense normal region takes many splits to isolate.
 */
public class IsolationForest {

    private static final int DEFAULT_TREE_COUNT = 40;
    private static final int DEFAULT_SUBSAMPLE_SIZE = 30;

    private final List<IsolationTree> trees;
    private final int subsampleSize;

    private IsolationForest(List<IsolationTree> trees, int subsampleSize) {
        this.trees = trees;
        this.subsampleSize = subsampleSize;
    }

    public static IsolationForest build(List<IsolationTree.Point> data, Random random) {
        return build(data, DEFAULT_TREE_COUNT, DEFAULT_SUBSAMPLE_SIZE, random);
    }

    public static IsolationForest build(List<IsolationTree.Point> data, int treeCount, int subsampleSize, Random random) {
        int effectiveSubsampleSize = Math.min(subsampleSize, data.size());
        List<IsolationTree> trees = new ArrayList<>(treeCount);
        for (int i = 0; i < treeCount; i++) {
            List<IsolationTree.Point> shuffled = new ArrayList<>(data);
            Collections.shuffle(shuffled, random);
            trees.add(IsolationTree.build(shuffled.subList(0, effectiveSubsampleSize), random));
        }
        return new IsolationForest(trees, effectiveSubsampleSize);
    }

    /**
     * Raw average path length across every tree. Shorter = more anomalous.
     */
    public double score(IsolationTree.Point point) {
        double total = 0.0;
        for (IsolationTree tree : trees) {
            total += tree.pathLength(point);
        }
        return total / trees.size();
    }

    /**
     * The standard Isolation Forest normalization, s(x,n) = 2^(-score/c(n)):
     * folds the raw path length into 0..1 where, unlike {@link #score}, a
     * HIGHER number means more anomalous (close to 1 = isolated fast, close
     * to 0.5 or below = needed as many splits as a typical point). c(n)
     * uses the per-tree subsample size, since that's the "n" each tree was
     * actually built over.
     */
    public double normalizedAnomalyScore(IsolationTree.Point point) {
        double c = IsolationTree.averagePathLengthCorrection(subsampleSize);
        if (c == 0.0) {
            return 0.0;
        }
        return Math.pow(2, -score(point) / c);
    }

    /**
     * Scores `data` against this forest's {@link #normalizedAnomalyScore}
     * (higher = more anomalous) and returns the value at the given
     * percentile (nearest-rank). Pass 90 to get a threshold that the top
     * 10% most-anomalous-looking training points sit above -- a new point
     * scoring higher than that stands out the same way they do.
     */
    public double percentileThreshold(List<IsolationTree.Point> data, double percentile) {
        List<Double> scores = new ArrayList<>(data.size());
        for (IsolationTree.Point point : data) {
            scores.add(normalizedAnomalyScore(point));
        }
        Collections.sort(scores);
        int index = (int) Math.ceil(percentile / 100.0 * scores.size()) - 1;
        index = Math.max(0, Math.min(scores.size() - 1, index));
        return scores.get(index);
    }
}
