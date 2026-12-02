package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.WorkerMetrics;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Batch consumer for {@link KafkaTopics#CHECKS_DUE} with concurrent per-batch fan-out and
 * batch-barrier manual offset acknowledgment (K-4, K-5, K-6).
 *
 * <p>Offsets are acknowledged only after every record in the polled batch has completed
 * (either discarded as stale/inactive, published and acked on {@code checks.results}, or
 * durably routed and acked on {@code checks.due.retry} / {@code checks.due.dlq}).
 */
@Component
@Profile("!test")
public class CheckDueConsumer {

    public static final String LISTENER_ID = "workerChecksDueListener";

    private static final Logger log = LoggerFactory.getLogger(CheckDueConsumer.class);

    private final WorkerCheckProcessor processor;
    private final WorkerProperties properties;
    private final ExecutorService batchExecutor;

    @Autowired
    public CheckDueConsumer(
            WorkerConfigCache configCache,
            HttpCheckExecutor httpCheckExecutor,
            CheckResultProducer checkResultProducer,
            WorkerProperties properties,
            ObjectMapper objectMapper,
            ObjectProvider<WorkerMetrics> metricsProvider) {
        this(
                configCache,
                httpCheckExecutor,
                checkResultProducer,
                properties,
                objectMapper,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public CheckDueConsumer(
            WorkerConfigCache configCache,
            HttpCheckExecutor httpCheckExecutor,
            CheckResultProducer checkResultProducer,
            WorkerProperties properties,
            ObjectMapper objectMapper,
            WorkerMetrics metrics,
            Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.processor = new WorkerCheckProcessor(
                configCache,
                httpCheckExecutor,
                checkResultProducer,
                properties,
                objectMapper,
                metrics,
                clock
        );
        AtomicInteger counter = new AtomicInteger(1);
        int threads = Math.max(4, this.properties.getMaxConcurrency());
        this.batchExecutor = Executors.newFixedThreadPool(threads, runnable -> {
            Thread thread = new Thread(runnable, "worker-batch-" + counter.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        });
    }

    @PreDestroy
    public void shutdown() {
        batchExecutor.shutdown();
        try {
            if (!batchExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                batchExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            batchExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.CHECKS_DUE,
            groupId = "${monitor.worker.kafka-consumer-group:monitoring-worker-group}",
            containerFactory = "workerKafkaListenerContainerFactory"
    )
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        if (records == null || records.isEmpty()) {
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            CompletableFuture<Void> wrapper = new CompletableFuture<>();
            AtomicReference<CompletableFuture<Void>> innerRef = new AtomicReference<>();
            CompletableFuture<Void> taskFuture = CompletableFuture.runAsync(() -> {
                if (wrapper.isDone()) {
                    return;
                }
                final CompletableFuture<Void> inner;
                try {
                    inner = processor.processRecord(record, 0);
                } catch (Throwable ex) {
                    wrapper.completeExceptionally(ex);
                    return;
                }
                innerRef.set(inner);
                if (wrapper.isDone()) {
                    inner.cancel(true);
                    return;
                }
                inner.whenComplete((ignored, ex) -> {
                    if (ex != null) {
                        wrapper.completeExceptionally(unwrapCompletionException(ex));
                    } else {
                        wrapper.complete(null);
                    }
                });
            }, batchExecutor);
            wrapper.whenComplete((ignored, ex) -> {
                if (wrapper.isCancelled()) {
                    taskFuture.cancel(true);
                    CompletableFuture<Void> inner = innerRef.get();
                    if (inner != null) {
                        inner.cancel(true);
                    }
                }
            });
            futures.add(wrapper);
        }

        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .get(properties.getBatchTimeoutMs(), TimeUnit.MILLISECONDS);
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            cancelIncompleteFutures(futures);
            log.warn("Interrupted while processing checks.due batch (size={}); leaving offsets uncommitted",
                    records.size());
        } catch (TimeoutException ex) {
            cancelIncompleteFutures(futures);
            log.error("Timed out after {} ms waiting for checks.due batch (size={}); leaving offsets uncommitted",
                    properties.getBatchTimeoutMs(), records.size());
            throw new IllegalStateException(
                    "Timed out processing checks.due batch after " + properties.getBatchTimeoutMs() + " ms", ex);
        } catch (ExecutionException ex) {
            cancelIncompleteFutures(futures);
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            log.error("Batch processing failed for checks.due (size={}); leaving offsets uncommitted: {}",
                    records.size(), cause.getMessage());
            throw new IllegalStateException("Failed to process checks.due batch", cause);
        }
    }

    private static void cancelIncompleteFutures(List<CompletableFuture<Void>> futures) {
        for (CompletableFuture<Void> future : futures) {
            if (!future.isDone()) {
                future.cancel(true);
            }
        }
    }

    private static Throwable unwrapCompletionException(Throwable throwable) {
        Throwable current = throwable;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
