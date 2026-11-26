package io.github.dhiyaancnirmal.messagerelay;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
@ConfigurationPropertiesScan
public class MessageRelayApplication {

    public static void main(String[] args) {
        SpringApplication.run(MessageRelayApplication.class, args);
    }
}
