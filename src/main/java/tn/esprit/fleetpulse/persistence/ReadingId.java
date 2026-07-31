package tn.esprit.fleetpulse.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * The composite primary key (event_id, recorded_at) as JPA requires it:
 * a separate @Embeddable class implementing equals/hashCode, since JPA uses
 * these to determine row identity for composite keys.
 */
@Embeddable
public class ReadingId implements Serializable {

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "recorded_at", nullable = false)
    private Instant recordedAt;

    protected ReadingId() {
        // required by JPA
    }

    public ReadingId(String eventId, Instant recordedAt) {
        this.eventId = UUID.fromString(eventId);
        this.recordedAt = recordedAt;
    }

    public UUID getEventId() {
        return eventId;
    }

    public Instant getRecordedAt() {
        return recordedAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ReadingId that)) return false;
        return Objects.equals(eventId, that.eventId)
                && Objects.equals(recordedAt, that.recordedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId, recordedAt);
    }
}