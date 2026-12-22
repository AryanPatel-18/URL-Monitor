package com.example.UrlMonitor.notification;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Registers {@link NotificationProperties} across all profiles (including {@code test})
 * and enables scheduled execution for {@link NotificationRetentionJob} outside the {@code test} profile.
 */
@Configuration
@EnableConfigurationProperties(NotificationProperties.class)
public class NotificationConfig {

    @Configuration
    @EnableScheduling
    @Profile("!test")
    static class NotificationSchedulingConfig {
    }
}
