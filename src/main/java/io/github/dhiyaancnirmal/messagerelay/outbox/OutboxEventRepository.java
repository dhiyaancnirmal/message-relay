package io.github.dhiyaancnirmal.messagerelay.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = """
            SELECT *
            FROM outbox_events
            WHERE (status = 'PENDING' AND next_attempt_at <= :now)
               OR (status = 'PROCESSING' AND claimed_at < :staleBefore)
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT :limit
            """, nativeQuery = true)
    List<OutboxEvent> findClaimableForUpdate(
            @Param("now") Instant now,
            @Param("staleBefore") Instant staleBefore,
            @Param("limit") int limit);

    long countByStatus(OutboxStatus status);

    List<OutboxEvent> findByMessageIdOrderByCreatedAt(UUID messageId);

    interface StatusCount {
        OutboxStatus getStatus();

        long getCount();
    }

    @Query("select e.status as status, count(e) as count from OutboxEvent e group by e.status")
    List<StatusCount> countGroupedByStatus();
}
