package com.example.UrlMonitor.monitor;

public class MonitorAccessDeniedException extends RuntimeException {
    public MonitorAccessDeniedException(String message) {
        super(message);
    }
}
