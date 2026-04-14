/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.enricher.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.util.ExceptionUtils;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * A {@link FailureEnricher} that publishes Flink job failure events to a Kafka topic as JSON.
 *
 * <p>Each failure triggers an async send to the configured Kafka topic (default:
 * {@code flink-diagnostics}) using the IO executor provided by the enricher {@link Context}. The
 * enricher attaches a single label to the failure:
 *
 * <ul>
 *   <li>{@value #OUTPUT_KEY_PUBLISHED} — {@code "true"} if the Kafka send succeeded, {@code
 *       "false"} otherwise.
 * </ul>
 *
 * <p>The JSON payload contains:
 *
 * <pre>
 * {
 *   "timestamp":      "2024-01-15T10:30:00Z",   // ISO-8601 UTC
 *   "jobId":          "a1b2c3d4...",
 *   "jobName":        "MyFlinkJob",
 *   "failureType":    "TASK",                    // TASK | GLOBAL | TASK_MANAGER
 *   "exceptionClass": "java.lang.RuntimeException",
 *   "message":        "Something went wrong",
 *   "stackTrace":     "java.lang.RuntimeException: ...\n\tat ..."
 * }
 * </pre>
 *
 * <p>The stack trace is truncated to {@link KafkaDiagnosticsOptions#MAX_STACK_TRACE_LENGTH}
 * characters to avoid oversized Kafka messages.
 *
 * <h3>Configuration</h3>
 *
 * <p>See {@link KafkaDiagnosticsOptions} for all available options.
 *
 * <h3>Deployment</h3>
 *
 * <ol>
 *   <li>Build: {@code mvn clean package}
 *   <li>Copy the shaded JAR to {@code $FLINK_HOME/plugins/kafka-failure-enricher/}
 *   <li>In {@code flink-conf.yaml}:
 *       <pre>
 *         jobmanager.failure-enrichers: org.apache.flink.enricher.kafka.KafkaDiagnosticsFailureEnricher
 *         failure-enricher.kafka.bootstrap-servers: broker1:9092,broker2:9092
 *         failure-enricher.kafka.topic: flink-diagnostics
 *       </pre>
 * </ol>
 */
public class KafkaDiagnosticsFailureEnricher implements FailureEnricher {

    private static final Logger LOG =
            LoggerFactory.getLogger(KafkaDiagnosticsFailureEnricher.class);

    /** Label key attached to each failure indicating whether the Kafka publish succeeded. */
    static final String OUTPUT_KEY_PUBLISHED = "kafka-diagnostics-published";

    private static final Set<String> OUTPUT_KEYS =
            Collections.singleton(OUTPUT_KEY_PUBLISHED);

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final int maxStackTraceLength;
    private final ObjectMapper objectMapper;

    /**
     * Creates a new enricher.
     *
     * <p>A JVM shutdown hook is registered to flush and close the producer gracefully when the
     * TaskManager or JobManager JVM exits.
     *
     * @param producer pre-configured Kafka producer (owned by this enricher)
     * @param topic Kafka topic to publish to
     * @param maxStackTraceLength maximum characters from the stack trace to include in the payload
     */
    KafkaDiagnosticsFailureEnricher(
            KafkaProducer<String, String> producer, String topic, int maxStackTraceLength) {
        this.producer = producer;
        this.topic = topic;
        this.maxStackTraceLength = maxStackTraceLength;
        this.objectMapper = new ObjectMapper();

        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(this::closeProducer, "kafka-failure-enricher-shutdown"));
    }

    @Override
    public Set<String> getOutputKeys() {
        return OUTPUT_KEYS;
    }

    /**
     * Builds a JSON diagnostics payload and sends it to Kafka asynchronously on the IO executor.
     *
     * <p>The returned future resolves to {@code {kafka-diagnostics-published: "true"}} on success
     * or {@code {kafka-diagnostics-published: "false"}} if the Kafka send fails, so that a Kafka
     * outage never blocks the Flink failure-handling path.
     */
    @Override
    public CompletableFuture<Map<String, String>> processFailure(
            Throwable cause, Context context) {

        CompletableFuture<Map<String, String>> future = new CompletableFuture<>();

        context.getIOExecutor()
                .execute(
                        () -> {
                            try {
                                String payload = buildPayload(cause, context);
                                String messageKey =
                                        context.getJobId().toHexString();

                                ProducerRecord<String, String> record =
                                        new ProducerRecord<>(topic, messageKey, payload);

                                Callback callback =
                                        (metadata, sendException) -> {
                                            if (sendException != null) {
                                                LOG.error(
                                                        "Failed to publish failure event to Kafka topic '{}'",
                                                        topic,
                                                        sendException);
                                                future.complete(
                                                        Collections.singletonMap(
                                                                OUTPUT_KEY_PUBLISHED, "false"));
                                            } else {
                                                LOG.debug(
                                                        "Published failure event to topic '{}'"
                                                                + ", partition {}, offset {}",
                                                        topic,
                                                        metadata.partition(),
                                                        metadata.offset());
                                                future.complete(
                                                        Collections.singletonMap(
                                                                OUTPUT_KEY_PUBLISHED, "true"));
                                            }
                                        };

                                producer.send(record, callback);

                            } catch (Exception e) {
                                LOG.error(
                                        "Unexpected error building/sending Kafka diagnostics event",
                                        e);
                                // Complete with false rather than exceptionally so that
                                // FailureEnricherUtils.labelFailure() continues without errors.
                                future.complete(
                                        Collections.singletonMap(OUTPUT_KEY_PUBLISHED, "false"));
                            }
                        });

        return future;
    }

    // -----------------------------------------------------------------------
    //  Internal helpers
    // -----------------------------------------------------------------------

    private String buildPayload(Throwable cause, Context context) throws Exception {
        String stackTrace = ExceptionUtils.stringifyException(cause);
        if (stackTrace.length() > maxStackTraceLength) {
            stackTrace = stackTrace.substring(0, maxStackTraceLength) + "\n...[truncated]";
        }

        // LinkedHashMap preserves insertion order in the JSON output.
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("timestamp", Instant.now().toString());
        event.put("jobId", context.getJobId().toHexString());
        event.put("jobName", context.getJobName());
        event.put("failureType", context.getFailureType().name());
        event.put("exceptionClass", cause.getClass().getName());
        event.put("message", cause.getMessage());
        event.put("stackTrace", stackTrace);

        return objectMapper.writeValueAsString(event);
    }

    private void closeProducer() {
        try {
            LOG.info("Closing KafkaDiagnosticsFailureEnricher Kafka producer");
            producer.close(Duration.ofSeconds(30));
        } catch (Exception e) {
            LOG.warn("Error closing Kafka producer in KafkaDiagnosticsFailureEnricher", e);
        }
    }
}
