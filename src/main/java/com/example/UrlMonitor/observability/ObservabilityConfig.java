package com.example.UrlMonitor.observability;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.config.MeterFilter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Locale;

/**
 * Base Micrometer configuration for Monitor URLs observability.
 *
 * <p>Attaches a bounded {@code process_role} common tag derived from {@link ProcessRoleProperties}
 * so multi-role deployments remain distinguishable in Prometheus without high-cardinality labels.
 */
@Configuration
public class ObservabilityConfig {

    @Bean
    public MeterFilter processRoleCommonTagFilter(ObjectProvider<ProcessRoleProperties> rolePropertiesProvider) {
        ProcessRoleProperties properties = rolePropertiesProvider.getIfAvailable();
        String role = properties != null && properties.getActive() != null
                ? properties.getActive().name().toLowerCase(Locale.ROOT)
                : "all";
        return MeterFilter.commonTags(Tags.of("process_role", role));
    }
}
