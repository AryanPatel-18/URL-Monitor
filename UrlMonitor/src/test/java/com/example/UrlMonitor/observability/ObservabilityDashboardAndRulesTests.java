package com.example.UrlMonitor.observability;

import com.example.UrlMonitor.monitor.MonitorProperties;
import com.example.UrlMonitor.monitor.MonitorRepository;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorTestAllService;
import com.example.UrlMonitor.worker.HttpCheckExecutor;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.PlatformTransactionManager;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ObservabilityDashboardAndRulesTests {

    private static final Pattern PROM_DURATION_PATTERN = Pattern.compile("^([0-9]+(ms|s|m|h|d|w|y))+$");
    private static final Pattern MONITOR_URLS_METRIC_PATTERN = Pattern.compile("\\b(monitor_urls_[a-z0-9_]+)\\b");

    private static final List<String> EXPECTED_ALERT_NAMES = List.of(
            "MonitorUrlsTargetDown",
            "MonitorUrlsInstanceDown",
            "SchedulerTickLagSloWarning",
            "SchedulerTickLagCritical",
            "SchedulerDispatchExpired",
            "OutboxBacklogHigh",
            "OutboxPublishPermanentFailure",
            "WorkerConcurrencySaturation",
            "WorkerDlqMessages",
            "WorkerTimeoutRateHigh",
            "WorkerStaleJobsHigh",
            "ResultProcessorDlqMessages",
            "NotificationDeliveryFailuresHigh",
            "NotificationDeadLetterMessages",
            "ApiLatencySloBreach",
            "ApiServer5xxRateHigh",
            "HikariPoolSaturation",
            "KafkaConsumerLagHigh"
    );

    @Test
    void prometheusConfigWiresAlertsAndDual9091Targets() throws IOException {
        Path prometheusPath = resolveObservabilityPath("observability/prometheus/prometheus.yml");
        Map<String, Object> root = loadYamlMap(prometheusPath);

        assertThat(asStringList(root.get("rule_files")))
                .contains("/etc/prometheus/alerts.yml");

        List<Map<String, Object>> scrapeConfigs = asMapList(root.get("scrape_configs"));
        assertThat(scrapeConfigs).isNotEmpty();

        Map<String, Object> dockerJob = findJob(scrapeConfigs, "monitor-urls-docker");
        assertThat(dockerJob.get("metrics_path")).isEqualTo("/actuator/prometheus");
        assertThat(extractTargets(dockerJob)).containsExactly("api:9091");
        assertThat(extractFirstStaticLabels(dockerJob)).containsEntry("environment", "docker");

        Map<String, Object> localJob = findJob(scrapeConfigs, "monitor-urls-local");
        assertThat(localJob.get("metrics_path")).isEqualTo("/actuator/prometheus");
        assertThat(extractTargets(localJob)).containsExactly("host.docker.internal:9091");
        assertThat(extractFirstStaticLabels(localJob)).containsEntry("environment", "local");
    }

    @Test
    void prometheusProdConfigCoversAllSixRolesAndWorkerDnsDiscovery() throws IOException {
        Path prometheusProdPath = resolveObservabilityPath("observability/prometheus/prometheus.prod.yml");
        Map<String, Object> root = loadYamlMap(prometheusProdPath);

        assertThat(asStringList(root.get("rule_files")))
                .contains("/etc/prometheus/alerts.yml");

        List<Map<String, Object>> scrapeConfigs = asMapList(root.get("scrape_configs"));
        assertThat(scrapeConfigs).hasSize(6);

        Map<String, String> singletonJobs = Map.of(
                "monitor-urls-api", "api",
                "monitor-urls-outbox", "outbox",
                "monitor-urls-scheduler", "scheduler",
                "monitor-urls-result", "result",
                "monitor-urls-notification", "notification"
        );
        for (Map.Entry<String, String> entry : singletonJobs.entrySet()) {
            String jobName = entry.getKey();
            String role = entry.getValue();
            Map<String, Object> job = findJob(scrapeConfigs, jobName);
            assertThat(job.get("metrics_path")).isEqualTo("/actuator/prometheus");
            assertThat(extractTargets(job)).containsExactly(role + ":9091");
            assertThat(extractFirstStaticLabels(job))
                    .containsEntry("application", "UrlMonitor")
                    .containsEntry("environment", "prod")
                    .containsEntry("role", role);
        }

        Map<String, Object> workerJob = findJob(scrapeConfigs, "monitor-urls-worker");
        assertThat(workerJob.get("metrics_path")).isEqualTo("/actuator/prometheus");
        assertThat(workerJob).doesNotContainKey("static_configs");

        List<Map<String, Object>> dnsSdConfigs = asMapList(workerJob.get("dns_sd_configs"));
        assertThat(dnsSdConfigs).hasSize(1);
        Map<String, Object> workerDns = dnsSdConfigs.getFirst();
        assertThat(asStringList(workerDns.get("names"))).containsExactly("worker");
        assertThat(workerDns.get("type")).isEqualTo("A");
        assertThat(workerDns.get("port")).isEqualTo(9091);
        assertThat(workerDns.get("refresh_interval")).isEqualTo("15s");
        assertThat(workerDns).doesNotContainKey("labels");

        List<Map<String, Object>> relabelConfigs = asMapList(workerJob.get("relabel_configs"));
        assertThat(relabelConfigs).hasSize(3);
        Map<String, String> relabeledValues = new HashMap<>();
        for (Map<String, Object> relabelRule : relabelConfigs) {
            assertThat(asStringList(relabelRule.get("source_labels"))).containsExactly("__address__");
            relabeledValues.put(
                    asNonBlankString(relabelRule.get("target_label")),
                    asNonBlankString(relabelRule.get("replacement"))
            );
        }
        assertThat(relabeledValues)
                .containsEntry("application", "UrlMonitor")
                .containsEntry("environment", "prod")
                .containsEntry("role", "worker");
    }

    @Test
    void alertsYamlContainsValidRuleGroupsAndExactMetrics() throws IOException {
        Path alertsPath = resolveObservabilityPath("observability/prometheus/alerts.yml");
        Map<String, Object> root = loadYamlMap(alertsPath);

        List<Map<String, Object>> groups = asMapList(root.get("groups"));
        assertThat(groups).isNotEmpty();

        Set<String> validMetrics = registeredPrometheusMetricNames();
        List<String> foundAlerts = new ArrayList<>();
        String targetDownExpr = null;
        String instanceDownExpr = null;
        String kafkaLagExpr = null;

        for (Map<String, Object> group : groups) {
            assertThat(asNonBlankString(group.get("name"))).isNotBlank();
            List<Map<String, Object>> rules = asMapList(group.get("rules"));
            assertThat(rules).isNotEmpty();

            for (Map<String, Object> rule : rules) {
                String alertName = asNonBlankString(rule.get("alert"));
                String expr = asNonBlankString(rule.get("expr"));
                String forDuration = asNonBlankString(rule.get("for"));

                assertThat(forDuration).matches(PROM_DURATION_PATTERN);

                Map<String, Object> labels = asMap(rule.get("labels"));
                assertThat(asNonBlankString(labels.get("severity"))).isIn("warning", "critical");

                Map<String, Object> annotations = asMap(rule.get("annotations"));
                assertThat(asNonBlankString(annotations.get("summary"))).isNotBlank();
                assertThat(asNonBlankString(annotations.get("description"))).isNotBlank();

                assertReferencedMonitorMetricsExist(expr, validMetrics, "alerts.yml rule " + alertName);

                foundAlerts.add(alertName);
                if ("MonitorUrlsTargetDown".equals(alertName)) {
                    targetDownExpr = expr;
                }
                if ("MonitorUrlsInstanceDown".equals(alertName)) {
                    instanceDownExpr = expr;
                }
                if ("KafkaConsumerLagHigh".equals(alertName)) {
                    kafkaLagExpr = expr;
                }
            }
        }

        assertThat(foundAlerts).containsAll(EXPECTED_ALERT_NAMES);
        assertThat(targetDownExpr)
                .isEqualTo("max(up{application=\"UrlMonitor\"}) == 0")
                .doesNotContain("by (job)");
        assertThat(instanceDownExpr)
                .isEqualTo("up{application=\"UrlMonitor\"} == 0");
        assertThat(kafkaLagExpr)
                .isNotNull()
                .contains("kafka_role")
                .contains("client_id")
                .doesNotContain("by (topic");
    }

    @Test
    void grafanaOverviewDashboardParsesCleanlyAndCoversAllPipelinePanels() throws IOException {
        Path dashboardPath = resolveObservabilityPath("observability/grafana/dashboards/monitor-urls-overview.json");
        JsonMapper mapper = JsonMapper.builder().build();
        JsonNode root = mapper.readTree(Files.readString(dashboardPath));

        assertThat(root.path("uid").asText()).isEqualTo("monitor-urls-overview");
        JsonNode panels = root.path("panels");
        assertThat(panels.isArray()).isTrue();
        assertThat(panels.size()).isGreaterThan(17);

        Set<String> validMetrics = registeredPrometheusMetricNames();
        List<String> allExpressions = new ArrayList<>();
        JsonNode panel4 = null;
        JsonNode panel6 = null;
        JsonNode panel15 = null;
        JsonNode panel16 = null;
        JsonNode panel17 = null;

        for (JsonNode panel : panels) {
            if ("row".equals(panel.path("type").asText())) {
                continue;
            }
            assertThat(panel.path("datasource").path("uid").asText())
                    .as("Datasource uid for panel %s", panel.path("id").asInt())
                    .isEqualTo("prometheus");

            JsonNode targets = panel.path("targets");
            assertThat(targets.isArray()).isTrue();
            assertThat(targets.size()).isGreaterThan(0);

            for (JsonNode target : targets) {
                String expr = target.path("expr").asText();
                assertThat(expr).isNotBlank();
                allExpressions.add(expr);
                assertReferencedMonitorMetricsExist(
                        expr, validMetrics, "dashboard panel " + panel.path("id").asInt());
            }

            switch (panel.path("id").asInt()) {
                case 4 -> panel4 = panel;
                case 6 -> panel6 = panel;
                case 15 -> panel15 = panel;
                case 16 -> panel16 = panel;
                case 17 -> panel17 = panel;
                default -> { }
            }
        }

        assertThat(panel4).isNotNull();
        assertThat(panel6).isNotNull();
        assertThat(panel15).isNotNull();
        assertThat(panel17).isNotNull();
        for (JsonNode scopedPanel : List.of(panel4, panel6, panel15, panel17)) {
            for (JsonNode target : scopedPanel.path("targets")) {
                assertThat(target.path("legendFormat").asText())
                        .as("Multi-role legend scoping on panel %s", scopedPanel.path("id").asInt())
                        .contains("{{process_role}}")
                        .contains("{{instance}}");
            }
        }
        assertThat(panel17.path("targets").get(0).path("expr").asText())
                .contains("sum by (id, process_role, instance)");

        assertThat(panel16).isNotNull();
        JsonNode panel16Targets = panel16.path("targets");
        assertThat(panel16Targets.get(0).path("legendFormat").asText())
                .contains("{{kafka_role}}")
                .contains("{{client_id}}");
        for (JsonNode target : panel16Targets) {
            assertThat(target.path("legendFormat").asText()).doesNotContain("{{topic}}");
        }

        String joinedExprs = String.join("\n", allExpressions);
        assertThat(joinedExprs)
                .contains("http_server_requests_seconds_bucket")
                .contains("ALERTS{alertstate=\"firing\"}")
                .contains("monitor_urls_scheduler_tick_duration_seconds_bucket")
                .contains("monitor_urls_scheduler_in_flight_dispatches")
                .contains("monitor_urls_scheduler_kafka_publish_latency_seconds_bucket")
                .contains("monitor_urls_scheduler_dispatch_retries_total")
                .contains("monitor_urls_scheduler_config_events_total")
                .contains("monitor_urls_scheduler_startup_recovery_duration_seconds_count")
                .contains("monitor_urls_scheduler_missed_executions_total")
                .contains("monitor_urls_worker_results_published_total")
                .contains("monitor_urls_worker_retries_total")
                .contains("monitor_urls_worker_dlq_total")
                .contains("monitor_urls_worker_config_cache_total")
                .contains("monitor_urls_result_out_of_order_skipped_total")
                .contains("monitor_urls_result_retention_deleted_total")
                .contains("monitor_urls_result_dlq_total")
                .contains("monitor_urls_result_notifications_total")
                .contains("monitor_urls_notification_skipped_total")
                .contains("monitor_urls_testall_executions_total")
                .contains("monitor_urls_testall_duration_seconds_bucket");
    }

    private static Set<String> registeredPrometheusMetricNames() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new SchedulerMetrics(registry);
        new WorkerMetrics(registry);
        new ResultProcessorMetrics(registry);
        new NotificationMetrics(registry);

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> meterRegistryProvider = mock(ObjectProvider.class);
        when(meterRegistryProvider.getIfAvailable()).thenReturn(registry);
        new MonitorTestAllService(
                mock(MonitorRepository.class),
                mock(MonitorRequestRepository.class),
                (PlatformTransactionManager) null,
                mock(HttpCheckExecutor.class),
                new MonitorProperties(),
                meterRegistryProvider
        );

        Set<String> names = new HashSet<>();
        for (Meter meter : registry.getMeters()) {
            String base = meter.getId().getName().replace('.', '_');
            switch (meter.getId().getType()) {
                case COUNTER -> names.add(base + "_total");
                case GAUGE -> names.add(base);
                case TIMER -> {
                    names.add(base + "_seconds_count");
                    names.add(base + "_seconds_sum");
                    if (!"monitor.urls.scheduler.startup.recovery.duration".equals(meter.getId().getName())) {
                        names.add(base + "_seconds_bucket");
                    }
                }
                default -> names.add(base);
            }
        }
        return names;
    }

    private static void assertReferencedMonitorMetricsExist(String expr, Set<String> validMetrics, String location) {
        Matcher matcher = MONITOR_URLS_METRIC_PATTERN.matcher(expr);
        while (matcher.find()) {
            String metric = matcher.group(1);
            assertThat(validMetrics)
                    .as("Unregistered monitor_urls metric '%s' referenced in %s", metric, location)
                    .contains(metric);
        }
    }

    private static Path resolveObservabilityPath(String relativeFromUrlMonitor) {
        Path direct = Path.of(relativeFromUrlMonitor);
        if (Files.exists(direct)) {
            return direct;
        }
        Path nested = Path.of("UrlMonitor").resolve(relativeFromUrlMonitor);
        if (Files.exists(nested)) {
            return nested;
        }
        throw new IllegalStateException("Could not locate " + relativeFromUrlMonitor);
    }

    private static Map<String, Object> loadYamlMap(Path path) throws IOException {
        Yaml yaml = new Yaml();
        Object loaded = yaml.load(Files.readString(path));
        return asMap(loaded);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        assertThat(value).isInstanceOf(Map.class);
        return (Map<String, Object>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asMapList(Object value) {
        assertThat(value).isInstanceOf(List.class);
        return (List<Map<String, Object>>) value;
    }

    @SuppressWarnings("unchecked")
    private static List<String> asStringList(Object value) {
        assertThat(value).isInstanceOf(List.class);
        return ((List<Object>) value).stream().map(String::valueOf).toList();
    }

    private static String asNonBlankString(Object value) {
        assertThat(value).isNotNull();
        String str = String.valueOf(value).trim();
        assertThat(str).isNotBlank();
        return str;
    }

    private static Map<String, Object> findJob(List<Map<String, Object>> scrapeConfigs, String jobName) {
        return scrapeConfigs.stream()
                .filter(job -> jobName.equals(job.get("job_name")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing scrape job: " + jobName));
    }

    private static List<String> extractTargets(Map<String, Object> job) {
        List<Map<String, Object>> staticConfigs = asMapList(job.get("static_configs"));
        assertThat(staticConfigs).isNotEmpty();
        return asStringList(staticConfigs.getFirst().get("targets"));
    }

    private static Map<String, Object> extractFirstStaticLabels(Map<String, Object> job) {
        List<Map<String, Object>> staticConfigs = asMapList(job.get("static_configs"));
        assertThat(staticConfigs).isNotEmpty();
        return asMap(staticConfigs.getFirst().get("labels"));
    }
}
