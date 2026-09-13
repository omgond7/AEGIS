package com.aegis;

import com.aegis.config.AegisProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(AegisProperties.class)
public class AegisServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(AegisServerApplication.class, args);
    }
}
