package io.github.dhiyaancnirmal.messagerelay.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "message-relay")
public class MessageRelayProperties {

    private Mode mode = Mode.OUTBOX;
    private final Outbox outbox = new Outbox();
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();
    private final Carrier carrier = new Carrier();
    private final RateLimit rateLimit = new RateLimit();

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = mode;
    }

    public Outbox getOutbox() {
        return outbox;
    }

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    public Carrier getCarrier() {
        return carrier;
    }

    public RateLimit getRateLimit() {
        return rateLimit;
    }

    public enum Mode {
        OUTBOX,
        NAIVE
    }

    public static class Outbox {
        private int workers = 2;
        private int batchSize = 10;
        private Duration pollDelay = Duration.ofMillis(25);
        private Duration staleClaimTimeout = Duration.ofSeconds(5);
        private Duration requestTimeout = Duration.ofMillis(500);
        private int maxAttempts = 8;
        private Duration baseBackoff = Duration.ofMillis(100);
        private Duration maxBackoff = Duration.ofSeconds(5);
        private double jitterRatio = 0.25;

        public int getWorkers() {
            return workers;
        }

        public void setWorkers(int workers) {
            this.workers = workers;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public Duration getPollDelay() {
            return pollDelay;
        }

        public void setPollDelay(Duration pollDelay) {
            this.pollDelay = pollDelay;
        }

        public Duration getStaleClaimTimeout() {
            return staleClaimTimeout;
        }

        public void setStaleClaimTimeout(Duration staleClaimTimeout) {
            this.staleClaimTimeout = staleClaimTimeout;
        }

        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getBaseBackoff() {
            return baseBackoff;
        }

        public void setBaseBackoff(Duration baseBackoff) {
            this.baseBackoff = baseBackoff;
        }

        public Duration getMaxBackoff() {
            return maxBackoff;
        }

        public void setMaxBackoff(Duration maxBackoff) {
            this.maxBackoff = maxBackoff;
        }

        public double getJitterRatio() {
            return jitterRatio;
        }

        public void setJitterRatio(double jitterRatio) {
            this.jitterRatio = jitterRatio;
        }
    }

    public static class CircuitBreaker {
        private boolean enabled = true;
        private int failureThreshold = 3;
        private Duration openDuration = Duration.ofSeconds(2);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getFailureThreshold() {
            return failureThreshold;
        }

        public void setFailureThreshold(int failureThreshold) {
            this.failureThreshold = failureThreshold;
        }

        public Duration getOpenDuration() {
            return openDuration;
        }

        public void setOpenDuration(Duration openDuration) {
            this.openDuration = openDuration;
        }
    }

    public static class Carrier {
        private boolean enabled = true;
        private Duration pollDelay = Duration.ofMillis(50);
        private int batchSize = 100;
        private Duration minDelay = Duration.ofMillis(20);
        private Duration maxDelay = Duration.ofMillis(150);
        private double failureRate = 0.05;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getPollDelay() {
            return pollDelay;
        }

        public void setPollDelay(Duration pollDelay) {
            this.pollDelay = pollDelay;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public Duration getMinDelay() {
            return minDelay;
        }

        public void setMinDelay(Duration minDelay) {
            this.minDelay = minDelay;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public double getFailureRate() {
            return failureRate;
        }

        public void setFailureRate(double failureRate) {
            this.failureRate = failureRate;
        }
    }

    public static class RateLimit {
        private int capacity = 200;
        private double refillPerSecond = 100;

        public int getCapacity() {
            return capacity;
        }

        public void setCapacity(int capacity) {
            this.capacity = capacity;
        }

        public double getRefillPerSecond() {
            return refillPerSecond;
        }

        public void setRefillPerSecond(double refillPerSecond) {
            this.refillPerSecond = refillPerSecond;
        }
    }
}
