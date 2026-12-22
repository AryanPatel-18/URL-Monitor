package com.example.UrlMonitor.system;

import com.example.UrlMonitor.auth.EmailVerificationSender;
import com.example.UrlMonitor.auth.LoggingEmailVerificationSender;
import com.example.UrlMonitor.auth.SmtpEmailVerificationSender;
import com.example.UrlMonitor.common.CommonConfig;
import com.example.UrlMonitor.common.LoadtestProperties;
import com.example.UrlMonitor.common.LoadtestTargetAllowlist;
import com.example.UrlMonitor.common.ProdSecurityValidator;
import com.example.UrlMonitor.notification.EmailSender;
import com.example.UrlMonitor.notification.LoggingEmailSender;
import com.example.UrlMonitor.notification.NotificationConfig;
import com.example.UrlMonitor.notification.SmtpEmailSender;
import com.example.UrlMonitor.worker.SsrfBlockedException;
import com.example.UrlMonitor.worker.SsrfValidator;
import com.example.UrlMonitor.worker.WorkerProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mock.env.MockEnvironment;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Verifies fail-closed {@link LoadtestTargetAllowlist}, {@link LoadtestProperties},
 * {@code application-loadtest.properties} SMTP isolation, and {@link SsrfValidator}
 * guard boundaries across profiles (Phase 7: PERF-01, T-07-07, T-07-08).
 */
class SystemResilienceTests {

    private final ApplicationContextRunner allowlistContextRunner = new ApplicationContextRunner()
            .withUserConfiguration(
                    CommonConfig.class,
                    WorkerPropertiesTestConfig.class,
                    LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class,
                    LoadtestTargetAllowlist.FallbackConfiguration.class,
                    SsrfValidator.class
            );

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(WorkerProperties.class)
    static class WorkerPropertiesTestConfig {
    }

    @Test
    void loadtestAllowlistRemainsFailClosedAcrossNonLoadtestProfilesAndCrashesWithProd() throws Exception {
        InetAddress dockerBridgeIp = InetAddress.getByName("172.18.0.5");
        InetAddress ipv6Ula = InetAddress.getByName("fd00::5");
        InetAddress publicIp = InetAddress.getByName("93.184.216.34");
        InetAddress loopback = InetAddress.getByName("127.0.0.1");
        InetAddress metadata = InetAddress.getByName("169.254.169.254");
        InetAddress cgnat = InetAddress.getByName("100.64.0.1");
        InetAddress zeroNetwork = InetAddress.getByName("0.1.2.3");
        InetAddress multicast = InetAddress.getByName("224.0.0.1");
        InetAddress ipv6LinkLocal = InetAddress.getByName("fe80::1");
        InetAddress ipv6Multicast = InetAddress.getByName("ff02::1");
        InetAddress v4MappedLoopback = InetAddress.getByAddress(
                "mock-target",
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, 127, 0, 0, 1}
        );
        InetAddress v4MappedMetadata = InetAddress.getByAddress(
                "mock-target",
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, (byte) 169, (byte) 254, (byte) 169, (byte) 254}
        );

        // Default, local, docker, test, and prod profiles must ALL remain fail-closed even if loadtest properties are set
        for (String profile : List.of("", "local", "docker", "test", "prod")) {
            ApplicationContextRunner runner = allowlistContextRunner.withPropertyValues(
                    "monitor.loadtest.mock-allowlist-enabled=true",
                    "monitor.loadtest.allowed-targets=mock-target:8089"
            );
            if (!profile.isEmpty()) {
                runner = runner.withPropertyValues("spring.profiles.active=" + profile);
            }
            runner.run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(LoadtestTargetAllowlist.class);
                assertThat(ctx).doesNotHaveBean(LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class);
                LoadtestTargetAllowlist allowlist = ctx.getBean(LoadtestTargetAllowlist.class);
                assertThat(allowlist.isAllowed("mock-target", 8089, null)).isFalse();
                assertThat(allowlist.isAllowed("mock-target", 8089, dockerBridgeIp)).isFalse();
            });
        }

        // loadtest profile with mock-allowlist-enabled=false stays fail-closed
        allowlistContextRunner
                .withPropertyValues(
                        "spring.profiles.active=loadtest",
                        "monitor.loadtest.mock-allowlist-enabled=false",
                        "monitor.loadtest.allowed-targets=mock-target:8089"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).doesNotHaveBean(LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class);
                    LoadtestTargetAllowlist allowlist = ctx.getBean(LoadtestTargetAllowlist.class);
                    assertThat(allowlist.isAllowed("mock-target", 8089, dockerBridgeIp)).isFalse();
                });

        // loadtest + prod (or production) + mock-allowlist-enabled=true MUST fail startup with IllegalStateException
        for (String forbiddenProfile : List.of("loadtest,prod", "loadtest,production")) {
            allowlistContextRunner
                    .withPropertyValues(
                            "spring.profiles.active=" + forbiddenProfile,
                            "monitor.loadtest.mock-allowlist-enabled=true",
                            "monitor.loadtest.allowed-targets=mock-target:8089"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasFailed();
                        assertThat(ctx.getStartupFailure())
                                .hasRootCauseInstanceOf(IllegalStateException.class);
                    });
        }

        // loadtest + mock-allowlist-enabled=true with empty allowedTargets MUST fail startup
        allowlistContextRunner
                .withPropertyValues(
                        "spring.profiles.active=loadtest",
                        "monitor.loadtest.mock-allowlist-enabled=true",
                        "monitor.loadtest.allowed-targets="
                )
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalStateException.class);
                });

        // loadtest + mock-allowlist-enabled=true + mock-target:8089 allows ONLY mock-target:8089 on RFC1918/ULA/public
        allowlistContextRunner
                .withPropertyValues(
                        "spring.profiles.active=loadtest",
                        "monitor.loadtest.mock-allowlist-enabled=true",
                        "monitor.loadtest.allowed-targets=mock-target:8089"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class);
                    assertThat(ctx).hasSingleBean(SsrfValidator.class);
                    LoadtestTargetAllowlist allowlist = ctx.getBean(LoadtestTargetAllowlist.class);

                    assertThat(allowlist.isAllowed("mock-target", 8089, null)).isTrue();
                    assertThat(allowlist.isAllowed("Mock-Target.", 8089, dockerBridgeIp)).isTrue();
                    assertThat(allowlist.isAllowed("mock-target", 8089, ipv6Ula)).isTrue();
                    assertThat(allowlist.isAllowed("mock-target", 8089, publicIp)).isTrue();

                    assertThat(allowlist.isAllowed("mock-target", 80, dockerBridgeIp)).isFalse();
                    assertThat(allowlist.isAllowed("postgres", 5432, dockerBridgeIp)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, loopback)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, metadata)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, cgnat)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, zeroNetwork)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, multicast)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, ipv6LinkLocal)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, ipv6Multicast)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, v4MappedLoopback)).isFalse();
                    assertThat(allowlist.isAllowed("mock-target", 8089, v4MappedMetadata)).isFalse();
                });
    }

    @Test
    void applicationLoadtestPropertiesOptsIntoMockTargetAndForcesLoggingEmailSenders() throws Exception {
        Class<?> emailFallbackConfig = Class.forName(
                "com.example.UrlMonitor.notification.LoggingEmailSender$FallbackConfiguration");
        Class<?> verificationFallbackConfig = Class.forName(
                "com.example.UrlMonitor.auth.LoggingEmailVerificationSender$FallbackConfiguration");

        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(
                        CommonConfig.class,
                        LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class,
                        LoadtestTargetAllowlist.FallbackConfiguration.class,
                        NotificationConfig.class,
                        SmtpEmailSender.class,
                        emailFallbackConfig,
                        SmtpEmailVerificationSender.class,
                        verificationFallbackConfig
                )
                .withBean(JavaMailSender.class, () -> mock(JavaMailSender.class))
                .withPropertyValues(
                        "spring.profiles.active=loadtest",
                        "MAIL_HOST=smtp.gmail.com",
                        "MAIL_USERNAME=alerts@example.com",
                        "MAIL_PASSWORD=super-secret"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    LoadtestProperties props = ctx.getBean(LoadtestProperties.class);
                    assertThat(props.isMockAllowlistEnabled()).isTrue();
                    assertThat(props.getAllowedTargets()).containsExactly("mock-target:8089");

                    assertThat(ctx.getEnvironment().getProperty("spring.mail.host")).isEmpty();
                    assertThat(ctx.getEnvironment().getProperty("spring.mail.username")).isEmpty();
                    assertThat(ctx.getEnvironment().getProperty("spring.mail.password")).isEmpty();
                    assertThat(ctx.getEnvironment().getProperty("management.health.mail.enabled")).isEqualTo("false");

                    assertThat(ctx).hasSingleBean(EmailSender.class);
                    assertThat(ctx).hasSingleBean(LoggingEmailSender.class);
                    assertThat(ctx).doesNotHaveBean(SmtpEmailSender.class);

                    assertThat(ctx).hasSingleBean(EmailVerificationSender.class);
                    assertThat(ctx).hasSingleBean(LoggingEmailVerificationSender.class);
                    assertThat(ctx).doesNotHaveBean(SmtpEmailVerificationSender.class);
                });
    }

    @Test
    void loadtestPropertiesValidatesStrictHostPortTuplesAndRejectsUnsafeTargets() {
        LoadtestProperties defaults = new LoadtestProperties();
        assertThat(defaults.isMockAllowlistEnabled()).isFalse();
        assertThat(defaults.getAllowedTargets()).isEmpty();

        LoadtestProperties valid = new LoadtestProperties();
        valid.setAllowedTargets(Set.of("Mock-Target.:8089"));
        assertThat(valid.getAllowedTargets()).containsExactly("mock-target:8089");

        valid.setAllowedTargets(null);
        assertThat(valid.getAllowedTargets()).isEmpty();

        List<String> invalidTargets = List.of(
                "",
                "   ",
                "localhost:8089",
                "sub.localhost:8089",
                "127.0.0.1:8089",
                "169.254.169.254:80",
                "172.18.0.5:8089",
                "[::1]:8089",
                "::1:8089",
                "*.mock:8089",
                "api.internal:8089",
                "printer.local:8089",
                "1.0.0.127.in-addr.arpa:8089",
                "host.localdomain:8089",
                "mock-target",
                "mock-target:0",
                "mock-target:70000",
                "mock-target:abc",
                "user@mock-target:8089",
                "mock-target/path:8089"
        );

        for (String invalidTarget : invalidTargets) {
            assertThatThrownBy(() -> new LoadtestProperties().setAllowedTargets(Set.of(invalidTarget)))
                    .as("Expected IllegalArgumentException for allowedTargets entry '%s'", invalidTarget)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void ssrfValidatorIsolatesLoadtestAllowlistAndBlocksRebindingAndInternalServices() throws Exception {
        InetAddress dockerBridgeIp = InetAddress.getByName("172.18.0.5");
        InetAddress ipv6Ula = InetAddress.getByName("fd00::5");
        InetAddress loopback = InetAddress.getByName("127.0.0.1");
        InetAddress v4MappedLoopback = InetAddress.getByAddress(
                "mock-target",
                new byte[]{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, 127, 0, 0, 1}
        );
        InetAddress metadata = InetAddress.getByName("169.254.169.254");
        InetAddress cgnat = InetAddress.getByName("100.64.0.1");
        InetAddress unspecified = InetAddress.getByName("0.0.0.0");
        InetAddress zeroNetwork = InetAddress.getByName("0.1.2.3");
        InetAddress ipv6SiteLocal = InetAddress.getByName("fec0::1");
        InetAddress ipv6LinkLocal = InetAddress.getByName("fe80::1");
        InetAddress ipv6Documentation = InetAddress.getByName("2001:db8::1");

        SsrfValidator.DnsResolver staticDockerResolver = host -> switch (host) {
            case "mock-target", "postgres", "redis", "kafka" -> new InetAddress[]{dockerBridgeIp};
            default -> new InetAddress[]{InetAddress.getByName(host)};
        };

        // 1. Default denyAll() and legacy 1-arg / 2-arg constructors block http://mock-target:8089/ok
        WorkerProperties workerProps = new WorkerProperties();
        SsrfValidator legacyOneArg = new SsrfValidator(workerProps);
        SsrfValidator legacyTwoArg = new SsrfValidator(Set.of(80, 443), staticDockerResolver);
        SsrfValidator denyAllThreeArg = new SsrfValidator(Set.of(80, 443), staticDockerResolver, LoadtestTargetAllowlist.denyAll());

        assertThatThrownBy(() -> legacyOneArg.validateAndResolve(URI.create("http://172.18.0.5:8089/ok")))
                .isInstanceOf(SsrfBlockedException.class);
        assertThatThrownBy(() -> legacyTwoArg.validateAndResolve(URI.create("http://mock-target:8089/ok")))
                .isInstanceOf(SsrfBlockedException.class);
        assertThatThrownBy(() -> denyAllThreeArg.validateAndResolve(URI.create("http://mock-target:8089/ok")))
                .isInstanceOf(SsrfBlockedException.class);

        // 2. Active @Profile("loadtest") allowlist for mock-target:8089
        MockEnvironment loadtestEnv = new MockEnvironment().withProperty("spring.profiles.active", "loadtest");
        LoadtestProperties loadtestProps = new LoadtestProperties();
        loadtestProps.setMockAllowlistEnabled(true);
        loadtestProps.setAllowedTargets(Set.of("mock-target:8089"));
        LoadtestTargetAllowlist activeAllowlist =
                new LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist(loadtestEnv, loadtestProps);

        SsrfValidator dockerValidator = new SsrfValidator(Set.of(80, 443), staticDockerResolver, activeAllowlist);
        SsrfValidator.ValidatedTarget okDocker = dockerValidator.validateAndResolve(URI.create("http://mock-target:8089/ok"));
        assertThat(okDocker.host()).isEqualTo("mock-target");
        assertThat(okDocker.port()).isEqualTo(8089);
        assertThat(okDocker.resolvedAddresses()).containsExactly(dockerBridgeIp);

        SsrfValidator ulaValidator = new SsrfValidator(
                Set.of(80, 443),
                host -> new InetAddress[]{ipv6Ula},
                activeAllowlist
        );
        assertThat(ulaValidator.validateAndResolve(URI.create("http://mock-target:8089/ok")).resolvedAddresses())
                .containsExactly(ipv6Ula);

        // 3. DNS rebinding to restricted IPs MUST still throw SsrfBlockedException even for mock-target:8089
        List<InetAddress[]> reboundAddressSets = List.of(
                new InetAddress[]{loopback},
                new InetAddress[]{v4MappedLoopback},
                new InetAddress[]{metadata},
                new InetAddress[]{cgnat},
                new InetAddress[]{unspecified},
                new InetAddress[]{zeroNetwork},
                new InetAddress[]{ipv6SiteLocal},
                new InetAddress[]{ipv6LinkLocal},
                new InetAddress[]{ipv6Documentation},
                new InetAddress[]{dockerBridgeIp, loopback}
        );
        for (InetAddress[] reboundAddresses : reboundAddressSets) {
            SsrfValidator rebindingValidator = new SsrfValidator(
                    Set.of(80, 443),
                    host -> reboundAddresses,
                    activeAllowlist
            );
            assertThatThrownBy(() -> rebindingValidator.validateAndResolve(URI.create("http://mock-target:8089/ok")))
                    .as("Expected SSRF block for DNS rebind result %s", reboundAddresses[0])
                    .isInstanceOf(SsrfBlockedException.class);
        }

        // 4. Non-allowlisted port, internal services, metadata IP, userInfo, fragment, and non-HTTP scheme remain blocked
        List<String> blockedUrls = List.of(
                "http://mock-target:80/ok",
                "http://postgres:5432/",
                "http://redis:6379/",
                "http://kafka:29092/",
                "http://169.254.169.254/latest/meta-data/",
                "http://user@mock-target:8089/ok",
                "http://mock-target:8089/ok#frag",
                "ftp://mock-target:8089/ok"
        );
        for (String blockedUrl : blockedUrls) {
            assertThatThrownBy(() -> dockerValidator.validateAndResolve(URI.create(blockedUrl)))
                    .as("Expected SSRF block for %s", blockedUrl)
                    .isInstanceOf(SsrfBlockedException.class);
        }
    }

    @Test
    void prodProfileBindsHardenedDefaultsAndIsolatesLoadtestAllowlist() {
        String validAesKey = Base64.getEncoder()
                .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
        String validJwtSecret = "0123456789abcdef0123456789abcdef";

        ApplicationContextRunner prodRunner = new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(
                        CommonConfig.class,
                        ProdSecurityValidator.class,
                        LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class,
                        LoadtestTargetAllowlist.FallbackConfiguration.class
                );

        for (String profile : List.of("prod", "production")) {
            prodRunner.withPropertyValues(
                            "spring.profiles.active=" + profile,
                            "spring.datasource.password=prod-db-secret",
                            "spring.data.redis.password=prod-redis-secret",
                            "monitor.auth.jwt.secret=" + validJwtSecret,
                            "monitor.encryption.active-key-version=1",
                            "monitor.encryption.keys=1:" + validAesKey,
                            "monitor.loadtest.mock-allowlist-enabled=true",
                            "monitor.loadtest.allowed-targets=mock-target:8089"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(ProdSecurityValidator.class);
                        assertThat(ctx).doesNotHaveBean(LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class);
                        assertThat(ctx.getBean(LoadtestTargetAllowlist.class).isAllowed("mock-target", 8089, null))
                                .isFalse();

                        assertThat(ctx.getEnvironment().getProperty("management.server.port"))
                                .isEqualTo("9091");
                        assertThat(ctx.getEnvironment().getProperty("management.health.mail.enabled"))
                                .isEqualTo("false");
                        assertThat(ctx.getEnvironment().getProperty("server.forward-headers-strategy"))
                                .isEqualTo("framework");
                        assertThat(ctx.getEnvironment().getProperty("server.shutdown"))
                                .isEqualTo("graceful");
                    });
        }
    }

    @Test
    void prodSecurityValidatorFailsFastWithoutEchoingSecretsAndBlocksLoadtestCoActivation() {
        String validAesKey = Base64.getEncoder()
                .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
        String validJwtSecret = "0123456789abcdef0123456789abcdef";

        ApplicationContextRunner prodRunner = new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withUserConfiguration(
                        CommonConfig.class,
                        ProdSecurityValidator.class,
                        LoadtestTargetAllowlist.ProfileScopedLoadtestTargetAllowlist.class,
                        LoadtestTargetAllowlist.FallbackConfiguration.class
                );

        for (String forbiddenProfiles : List.of("prod,loadtest", "production,loadtest")) {
            prodRunner.withPropertyValues(
                            "spring.profiles.active=" + forbiddenProfiles,
                            "spring.datasource.password=prod-db-secret",
                            "spring.data.redis.password=prod-redis-secret",
                            "monitor.auth.jwt.secret=" + validJwtSecret,
                            "monitor.encryption.active-key-version=1",
                            "monitor.encryption.keys=1:" + validAesKey
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasFailed();
                        assertThat(ctx.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class);
                    });
        }

        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                "replace_with_db_secret_marker",
                "spring.datasource.password=replace_with_db_secret_marker",
                "spring.data.redis.password=prod-redis-secret",
                "monitor.auth.jwt.secret=" + validJwtSecret,
                "monitor.encryption.keys=1:" + validAesKey
        );
        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                "replace_with_redis_secret_marker",
                "spring.datasource.password=prod-db-secret",
                "spring.data.redis.password=replace_with_redis_secret_marker",
                "monitor.auth.jwt.secret=" + validJwtSecret,
                "monitor.encryption.keys=1:" + validAesKey
        );
        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                "short-jwt-secret-marker",
                "spring.datasource.password=prod-db-secret",
                "spring.data.redis.password=prod-redis-secret",
                "monitor.auth.jwt.secret=short-jwt-secret-marker",
                "monitor.encryption.keys=1:" + validAesKey
        );
        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                "",
                "spring.datasource.password=prod-db-secret",
                "spring.data.redis.password=prod-redis-secret",
                "monitor.auth.jwt.secret=",
                "monitor.encryption.keys=1:" + validAesKey
        );
        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                "bad_aes_key_secret_marker",
                "spring.datasource.password=prod-db-secret",
                "spring.data.redis.password=prod-redis-secret",
                "monitor.auth.jwt.secret=" + validJwtSecret,
                "monitor.encryption.active-key-version=1",
                "monitor.encryption.keys=bad_aes_key_secret_marker"
        );
        assertProdValidationFailsWithoutSecretEcho(
                prodRunner,
                validAesKey,
                "spring.datasource.password=prod-db-secret",
                "spring.data.redis.password=prod-redis-secret",
                "monitor.auth.jwt.secret=" + validJwtSecret,
                "monitor.encryption.active-key-version=2",
                "monitor.encryption.keys=1:" + validAesKey
        );
    }

    private static void assertProdValidationFailsWithoutSecretEcho(
            ApplicationContextRunner prodRunner,
            String secretMarker,
            String... propertyValues) {
        prodRunner.withPropertyValues("spring.profiles.active=prod")
                .withPropertyValues(propertyValues)
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    Throwable failure = ctx.getStartupFailure();
                    assertThat(failure).hasRootCauseInstanceOf(IllegalStateException.class);
                    if (secretMarker != null && !secretMarker.isEmpty()) {
                        for (Throwable t = failure; t != null; t = t.getCause()) {
                            if (t.getMessage() != null) {
                                assertThat(t.getMessage()).doesNotContain(secretMarker);
                            }
                        }
                    }
                });
    }
}
