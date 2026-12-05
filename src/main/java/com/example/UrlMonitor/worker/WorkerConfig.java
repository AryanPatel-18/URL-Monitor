package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.monitor.MonitorProperties;
import com.example.UrlMonitor.monitor.RequestConfigEncryptor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import java.time.Clock;

/**
 * Registers {@link WorkerProperties} across all profiles and provides the isolated
 * {@code testAllHttpCheckExecutor} bean for on-demand {@code test-all} dry-runs (M-1, T-05.1-06).
 */
@Configuration
@EnableConfigurationProperties(WorkerProperties.class)
public class WorkerConfig {

    @Bean(name = "testAllHttpCheckExecutor")
    @Profile("!test")
    public HttpCheckExecutor testAllHttpCheckExecutor(
            MonitorProperties monitorProperties,
            WorkerProperties workerProperties,
            RequestConfigEncryptor requestConfigEncryptor,
            SsrfValidator ssrfValidator,
            ResponseAssertionEvaluator assertionEvaluator) {
        WorkerProperties testAllProperties = new WorkerProperties();
        testAllProperties.setMaxConcurrency(monitorProperties.getTestAll().getMaxConcurrency());
        testAllProperties.setMaxPerHost(monitorProperties.getTestAll().getMaxPerHost());
        testAllProperties.setAllowedPorts(workerProperties.getAllowedPorts());
        testAllProperties.setMaxRequestTimeoutMs(workerProperties.getMaxRequestTimeoutMs());
        testAllProperties.setMaxResponseBodyBytes(workerProperties.getMaxResponseBodyBytes());
        return new JavaHttpCheckExecutor(
                testAllProperties,
                requestConfigEncryptor,
                ssrfValidator,
                assertionEvaluator,
                null,
                Clock.systemUTC()
        );
    }
}
