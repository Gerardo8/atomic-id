package com.example.atomic_id_client;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.rsocket.RSocketRequester;

@SpringBootApplication
public class AtomicIdClientApplication {

    public static void main(String[] args) {
        SpringApplication.run(AtomicIdClientApplication.class, args);
    }

    @Bean
    public RSocketRequester rSocketRequester(RSocketRequester.Builder builder) {

        return builder.tcp("localhost", 8000);
    }

}
