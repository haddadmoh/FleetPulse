package tn.esprit.fleetpulse.dlt;

import java.time.Instant;

/**
 * One record read off sensor-readings.DLT, kept in memory for inspection.
 * key/payload are decoded best-effort as UTF-8 text since they're exactly
 * the bytes some consumer's deserializer couldn't parse -- there's no
 * schema to trust here. originalTopic/Partition/Offset trace back to where
 * the message came from; exceptionClass/Message say why it failed.
 */
public record DltEntry(
        int dltPartition,
        long dltOffset,
        String key,
        String payload,
        String exceptionClass,
        String exceptionMessage,
        String originalTopic,
        Integer originalPartition,
        Long originalOffset,
        Instant readAt
) {
}
