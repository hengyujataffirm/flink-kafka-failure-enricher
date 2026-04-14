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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.core.failure.FailureEnricherFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Factory for {@link KafkaDiagnosticsFailureEnricher}.
 *
 * <p>Reads Flink configuration, builds the Kafka {@link Properties}, and constructs the enricher.
 * Registered via Java SPI in {@code META-INF/services/org.apache.flink.core.failure.FailureEnricherFactory}.
 *
 * <h3>Minimal flink-conf.yaml</h3>
 *
 * <pre>
 * jobmanager.failure-enrichers: org.apache.flink.enricher.kafka.KafkaDiagnosticsFailureEnricher
 * failure-enricher.kafka.bootstrap-servers: broker1:9092,broker2:9092
 * </pre>
 *
 * <h3>Full example with SASL/SSL</h3>
 *
 * <pre>
 * jobmanager.failure-enrichers: org.apache.flink.enricher.kafka.KafkaDiagnosticsFailureEnricher
 * failure-enricher.kafka.bootstrap-servers: broker1:9092
 * failure-enricher.kafka.topic: flink-diagnostics
 * failure-enricher.kafka.acks: all
 * failure-enricher.kafka.retries: 5
 * failure-enricher.kafka.linger-ms: 50
 * failure-enricher.kafka.max-stack-trace-length: 8192
 * # Pass-through Kafka producer properties:
 * failure-enricher.kafka.producer.security.protocol: SASL_SSL
 * failure-enricher.kafka.producer.sasl.mechanism: PLAIN
 * failure-enricher.kafka.producer.sasl.jaas.config: >
 *   org.apache.kafka.common.security.plain.PlainLoginModule required
 *   username="user" password="secret";
 * </pre>
 */
public class KafkaDiagnosticsFailureEnricherFactory implements FailureEnricherFactory {

    private static final Logger LOG =
            LoggerFactory.getLogger(KafkaDiagnosticsFailureEnricherFactory.class);

    @Override
    public FailureEnricher createFailureEnricher(Configuration conf) {
        String topic = conf.get(KafkaDiagnosticsOptions.TOPIC);
        int maxStackTraceLength = conf.get(KafkaDiagnosticsOptions.MAX_STACK_TRACE_LENGTH);

        Properties kafkaProps = buildKafkaProperties(conf);

        LOG.info(
                "Creating KafkaDiagnosticsFailureEnricher — topic='{}', bootstrap.servers='{}'",
                topic,
                kafkaProps.getProperty("bootstrap.servers", "<not set>"));

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(kafkaProps, new StringSerializer(), new StringSerializer());

        return new KafkaDiagnosticsFailureEnricher(producer, topic, maxStackTraceLength);
    }

    // -----------------------------------------------------------------------
    //  Internal helpers
    // -----------------------------------------------------------------------

    /**
     * Builds Kafka {@link Properties} from the Flink {@link Configuration}.
     *
     * <p>Order of precedence (highest wins):
     * <ol>
     *   <li>Pass-through keys under {@value KafkaDiagnosticsOptions#KAFKA_PRODUCER_PASSTHROUGH_PREFIX}
     *   <li>Named options ({@code acks}, {@code retries}, {@code linger.ms})
     *   <li>Built-in defaults from {@link KafkaDiagnosticsOptions}
     * </ol>
     */
    private Properties buildKafkaProperties(Configuration conf) {
        Properties props = new Properties();

        // --- Required: bootstrap servers ---
        String bootstrapServers = conf.get(KafkaDiagnosticsOptions.BOOTSTRAP_SERVERS);
        if (bootstrapServers == null || bootstrapServers.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "'"
                            + KafkaDiagnosticsOptions.BOOTSTRAP_SERVERS.key()
                            + "' must be set in the Flink configuration for"
                            + " KafkaDiagnosticsFailureEnricher.");
        }
        props.setProperty("bootstrap.servers", bootstrapServers.trim());

        // --- Named options with defaults ---
        props.setProperty("acks", conf.get(KafkaDiagnosticsOptions.ACKS));
        props.setProperty("retries", String.valueOf(conf.get(KafkaDiagnosticsOptions.RETRIES)));
        props.setProperty("linger.ms", String.valueOf(conf.get(KafkaDiagnosticsOptions.LINGER_MS)));

        // --- Pass-through: strip prefix and forward directly to Kafka ---
        String prefix = KafkaDiagnosticsOptions.KAFKA_PRODUCER_PASSTHROUGH_PREFIX;
        conf.toMap()
                .forEach(
                        (key, value) -> {
                            if (key.startsWith(prefix)) {
                                String kafkaKey = key.substring(prefix.length());
                                props.setProperty(kafkaKey, value);
                                // Mask sensitive values in logs
                                String logValue =
                                        (kafkaKey.contains("password")
                                                        || kafkaKey.contains("secret")
                                                        || kafkaKey.contains("jaas"))
                                                ? "***"
                                                : value;
                                LOG.debug(
                                        "Kafka producer pass-through: '{}' = '{}'",
                                        kafkaKey,
                                        logValue);
                            }
                        });

        return props;
    }
}
