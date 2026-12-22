package com.example.UrlMonitor.monitor;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Registers {@link MonitorProperties} across all profiles.
 */
@Configuration
@EnableConfigurationProperties(MonitorProperties.class)
public class MonitorConfig {
}
