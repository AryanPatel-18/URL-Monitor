package com.example.UrlMonitor.common;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.EnumSet;
import java.util.Set;

/**
 * Process-role isolation properties supporting independent deployment of roles (Section 3.2).
 *
 * <p>Configure via {@code monitor.role.active} (e.g., {@code api}, {@code outbox}, {@code scheduler},
 * {@code worker}, {@code result}, {@code notification}, or {@code all} for local unified runs) or
 * combine multiple roles via {@code monitor.role.enabled}.
 */
@ConfigurationProperties(prefix = "monitor.role")
public class ProcessRoleProperties {

    public enum Role {
        ALL,
        API,
        OUTBOX,
        SCHEDULER,
        WORKER,
        RESULT,
        NOTIFICATION
    }

    private Role active = Role.ALL;
    private Set<Role> enabled = EnumSet.noneOf(Role.class);

    public Role getActive() {
        return active;
    }

    public void setActive(Role active) {
        this.active = active == null ? Role.ALL : active;
    }

    public Set<Role> getEnabled() {
        return enabled;
    }

    public void setEnabled(Set<Role> enabled) {
        this.enabled = enabled == null || enabled.isEmpty()
                ? EnumSet.noneOf(Role.class)
                : EnumSet.copyOf(enabled);
    }

    public boolean isEnabled(Role role) {
        if (role == null) {
            return false;
        }
        return active == Role.ALL
                || active == role
                || enabled.contains(Role.ALL)
                || enabled.contains(role);
    }

    public boolean isApiEnabled() {
        return isEnabled(Role.API);
    }

    public boolean isOutboxEnabled() {
        return isEnabled(Role.OUTBOX);
    }

    public boolean isSchedulerEnabled() {
        return isEnabled(Role.SCHEDULER);
    }

    public boolean isWorkerEnabled() {
        return isEnabled(Role.WORKER);
    }

    public boolean isResultEnabled() {
        return isEnabled(Role.RESULT);
    }

    public boolean isNotificationEnabled() {
        return isEnabled(Role.NOTIFICATION);
    }
}
