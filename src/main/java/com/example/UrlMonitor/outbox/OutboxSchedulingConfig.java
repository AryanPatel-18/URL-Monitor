package com.example.UrlMonitor.outbox;

import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Enables scheduled execution for {@link OutboxPublisher} outside the {@code test} profile.
 */
@Configuration
@EnableScheduling
@Profile("!test")
public class OutboxSchedulingConfig {
}
