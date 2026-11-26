package io.github.dhiyaancnirmal.messagerelay.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class HmacSignerTest {

    @Test
    void signsTimestampedPayloadWithHmacSha256() {
        assertThat(HmacSigner.sign("secret", "1700000000.{\"hello\":\"world\"}"))
                .isEqualTo("654f06c856baf080af3fa272934823257a542d35cf1f88099338f850a60601a4");
    }
}
