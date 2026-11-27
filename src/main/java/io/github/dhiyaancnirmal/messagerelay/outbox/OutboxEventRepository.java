package io.github.dhiyaancnirmal.messagerelay.outbox;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = """
            SELECT *
            FROM outbox_events
            WHERE (status = 'PENDING' AND next_attempt_at <= :now)
               OR (status = 'PROCESSING' AND claimed_at < :staleBefore)
               OR (status = 'PUBLISHED' AND claimed_at < :publishedStaleBefore)
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT :limit
            """, nativeQuery = true)
    List<OutboxEvent> findClaimableForUpdate(
            @Param("now") Instant now,
            @Param("staleBefore") Instant staleBefore,
            @Param("publishedStaleBefore") Instant publishedStaleBefore,
            @Param("limit") int limit);

    /**
     * Marks claimed rows as handed to SQS. The status and claim guard keeps a consumer's faster
     * DELIVERED or retry write from being overwritten.
     */
    @Modifying
    @Query("""
            update OutboxEvent e
            set e.status = io.github.dhiyaancnirmal.messagerelay.outbox.OutboxStatus.PUBLISHED,
                e.claimedAt = :now,
                e.updatedAt = :now
            where e.id in :ids
              and e.status = io.github.dhiyaancnirmal.messagerelay.outbox.OutboxStatus.PROCESSING
              and e.claimedBy = :workerId
            """)
    int markPublished(
            @Param("ids") Collection<UUID> ids,
            @Param("workerId") String workerId,
            @Param("now") Instant now);

    long countByStatus(OutboxStatus status);

    List<OutboxEvent> findByMessageIdOrderByCreatedAt(UUID messageId);

    interface StatusCount {
        OutboxStatus getStatus();

        long getCount();
    }

    @Query("select e.status as status, count(e) as count from OutboxEvent e group by e.status")
    List<StatusCount> countGroupedByStatus();
}
