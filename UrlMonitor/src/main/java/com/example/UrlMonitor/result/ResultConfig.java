package com.example.UrlMonitor.result;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Registers {@link ResultProperties} across all profiles and enables scheduled execution
 * for {@link ResultRetentionJob} and {@link com.example.UrlMonitor.incident.NotificationEventProducer}
 * outside the {@code test} profile.
 */
@Configuration
@EnableConfigurationProperties(ResultProperties.class)
public class ResultConfig {

    @Configuration
    @EnableScheduling
    @Profile("!test")
    static class ResultSchedulingConfig {
    }
}
