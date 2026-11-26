package io.github.dhiyaancnirmal.messagerelay.account;

import io.github.dhiyaancnirmal.messagerelay.webhook.WebhookEndpoint;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class AccountController {

    private final AccountService accountService;

    public AccountController(AccountService accountService) {
        this.accountService = accountService;
    }

    @PostMapping("/accounts")
    ResponseEntity<AccountResponse> createAccount(@Valid @RequestBody CreateAccountRequest request) {
        Account account = accountService.createAccount(request.name());
        return ResponseEntity.status(HttpStatus.CREATED).body(AccountResponse.from(account));
    }

    @PostMapping("/accounts/{accountId}/webhook-endpoints")
    ResponseEntity<EndpointCreatedResponse> createEndpoint(
            @PathVariable UUID accountId,
            @Valid @RequestBody CreateEndpointRequest request) {
        WebhookEndpoint endpoint = accountService.createEndpoint(accountId, request.url(), request.secret());
        return ResponseEntity.status(HttpStatus.CREATED).body(EndpointCreatedResponse.from(endpoint));
    }

    @GetMapping("/accounts/{accountId}/webhook-endpoints")
    List<EndpointResponse> listEndpoints(@PathVariable UUID accountId) {
        return accountService.listEndpoints(accountId).stream().map(EndpointResponse::from).toList();
    }

    public record CreateAccountRequest(@NotBlank @Size(max = 100) String name) {
    }

    public record AccountResponse(UUID id, String name, Instant createdAt) {
        static AccountResponse from(Account account) {
            return new AccountResponse(account.getId(), account.getName(), account.getCreatedAt());
        }
    }

    public record CreateEndpointRequest(
            @NotBlank @Size(max = 2048) String url,
            @Size(min = 16, max = 128) String secret) {
    }

    public record EndpointCreatedResponse(
            UUID id,
            UUID accountId,
            String url,
            String secret,
            boolean enabled,
            Instant createdAt) {
        static EndpointCreatedResponse from(WebhookEndpoint endpoint) {
            return new EndpointCreatedResponse(
                    endpoint.getId(),
                    endpoint.getAccountId(),
                    endpoint.getUrl(),
                    endpoint.getSecret(),
                    endpoint.isEnabled(),
                    endpoint.getCreatedAt());
        }
    }

    public record EndpointResponse(UUID id, UUID accountId, String url, boolean enabled, Instant createdAt) {
        static EndpointResponse from(WebhookEndpoint endpoint) {
            return new EndpointResponse(
                    endpoint.getId(),
                    endpoint.getAccountId(),
                    endpoint.getUrl(),
                    endpoint.isEnabled(),
                    endpoint.getCreatedAt());
        }
    }
}
