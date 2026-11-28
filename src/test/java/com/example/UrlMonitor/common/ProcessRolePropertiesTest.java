package com.example.UrlMonitor.common;

import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessRolePropertiesTest {

    @Test
    void allRoleEnablesEveryProcessRole() {
        ProcessRoleProperties props = new ProcessRoleProperties();
        assertThat(props.getActive()).isEqualTo(ProcessRoleProperties.Role.ALL);
        assertThat(props.isApiEnabled()).isTrue();
        assertThat(props.isOutboxEnabled()).isTrue();
        assertThat(props.isSchedulerEnabled()).isTrue();
        assertThat(props.isWorkerEnabled()).isTrue();
        assertThat(props.isResultEnabled()).isTrue();
        assertThat(props.isNotificationEnabled()).isTrue();
    }

    @Test
    void singleRoleIsolatesProcessCapabilities() {
        ProcessRoleProperties props = new ProcessRoleProperties();
        props.setActive(ProcessRoleProperties.Role.SCHEDULER);

        assertThat(props.isSchedulerEnabled()).isTrue();
        assertThat(props.isApiEnabled()).isFalse();
        assertThat(props.isOutboxEnabled()).isFalse();
        assertThat(props.isWorkerEnabled()).isFalse();
        assertThat(props.isResultEnabled()).isFalse();
        assertThat(props.isNotificationEnabled()).isFalse();
    }

    @Test
    void enabledSetAllowsCombiningApiAndOutbox() {
        ProcessRoleProperties props = new ProcessRoleProperties();
        props.setActive(ProcessRoleProperties.Role.API);
        props.setEnabled(Set.of(ProcessRoleProperties.Role.OUTBOX));

        assertThat(props.isApiEnabled()).isTrue();
        assertThat(props.isOutboxEnabled()).isTrue();
        assertThat(props.isSchedulerEnabled()).isFalse();
    }
}
