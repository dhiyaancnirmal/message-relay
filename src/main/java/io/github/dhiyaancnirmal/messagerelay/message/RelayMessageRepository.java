package io.github.dhiyaancnirmal.messagerelay.message;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface RelayMessageRepository extends JpaRepository<RelayMessage, UUID> {

    Optional<RelayMessage> findByAccountIdAndIdempotencyKey(UUID accountId, String idempotencyKey);

    List<RelayMessage> findByStatusAndCarrierDueAtLessThanEqualOrderByCarrierDueAt(
            MessageStatus status, Instant now, Pageable pageable);
}
