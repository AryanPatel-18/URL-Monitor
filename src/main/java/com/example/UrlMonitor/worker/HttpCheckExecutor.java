package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.monitor.MonitorExecutionTarget;

import java.util.concurrent.CompletableFuture;

/**
 * Asynchronous outbound HTTP check executor contract for monitoring workers.
 */
public interface HttpCheckExecutor {

    CompletableFuture<CheckResultEvent> execute(CheckDueEvent event, MonitorExecutionTarget target);
}
