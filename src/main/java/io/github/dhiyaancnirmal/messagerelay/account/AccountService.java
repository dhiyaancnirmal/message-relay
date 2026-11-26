package io.github.dhiyaancnirmal.messagerelay.account;

import io.github.dhiyaancnirmal.messagerelay.api.NotFoundException;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpointRepository;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AccountService {

    private final AccountRepository accountRepository;
    private final WebhookEndpointRepository endpointRepository;
    private final SecureRandom secureRandom = new SecureRandom();

    public AccountService(AccountRepository accountRepository, WebhookEndpointRepository endpointRepository) {
        this.accountRepository = accountRepository;
        this.endpointRepository = endpointRepository;
    }

    @Transactional
    public Account createAccount(String name) {
        return accountRepository.save(new Account(name, Instant.now()));
    }

    @Transactional
    public WebhookEndpoint createEndpoint(UUID accountId, String url, String secret) {
        if (!accountRepository.existsById(accountId)) {
            throw new NotFoundException("account not found");
        }
        validateHttpUrl(url);
        String endpointSecret = secret == null || secret.isBlank() ? generatedSecret() : secret;
        return endpointRepository.save(new WebhookEndpoint(accountId, url, endpointSecret, Instant.now()));
    }

    @Transactional(readOnly = true)
    public List<WebhookEndpoint> listEndpoints(UUID accountId) {
        if (!accountRepository.existsById(accountId)) {
            throw new NotFoundException("account not found");
        }
        return endpointRepository.findByAccountId(accountId);
    }

    private void validateHttpUrl(String url) {
        try {
            URI uri = new URI(url);
            if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                    || uri.getHost() == null) {
                throw new IllegalArgumentException("url must be an absolute http or https URL");
            }
        } catch (URISyntaxException exception) {
            throw new IllegalArgumentException("url must be a valid URI");
        }
    }

    private String generatedSecret() {
        byte[] bytes = new byte[32];
        secureRandom.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }
}
