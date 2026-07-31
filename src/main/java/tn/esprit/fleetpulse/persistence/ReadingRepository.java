package tn.esprit.fleetpulse.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

/**
 * Standard Spring Data repository. save() is what the Persistence Consumer
 * calls -- Spring Data JPA generates the actual SQL insert from this
 * interface, nothing to implement here.
 */
@Repository
public interface ReadingRepository extends JpaRepository<ReadingEntity, ReadingId> {
}