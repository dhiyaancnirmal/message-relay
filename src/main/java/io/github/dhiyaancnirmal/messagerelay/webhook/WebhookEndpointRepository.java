package io.github.dhiyaancnirmal.messagerelay.webhook;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface WebhookEndpointRepository extends JpaRepository<WebhookEndpoint, UUID> {

    List<WebhookEndpoint> findByAccountIdAndEnabledTrue(UUID accountId);

    List<WebhookEndpoint> findByAccountId(UUID accountId);
}
