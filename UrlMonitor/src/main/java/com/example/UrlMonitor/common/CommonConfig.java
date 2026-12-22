package com.example.UrlMonitor.common;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Registers shared configuration property beans in {@code com.example.UrlMonitor.common}.
 */
@Configuration
@EnableConfigurationProperties({ProcessRoleProperties.class, LoadtestProperties.class})
public class CommonConfig {
}
