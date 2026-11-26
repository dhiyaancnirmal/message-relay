package io.github.dhiyaancnirmal.messagerelay.outbox;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterEventRepository extends JpaRepository<DeadLetterEvent, UUID> {

    long countByReplayedAtIsNull();
}
