package io.github.dhiyaancnirmal.messagerelay.webhook;

public record DeliveryOutcome(boolean successful, String error) {

    public static DeliveryOutcome success() {
        return new DeliveryOutcome(true, null);
    }

    public static DeliveryOutcome failure(String error) {
        return new DeliveryOutcome(false, error);
    }
}
