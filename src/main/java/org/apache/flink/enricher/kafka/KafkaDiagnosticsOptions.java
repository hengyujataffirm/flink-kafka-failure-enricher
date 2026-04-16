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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

/**
 * Configuration options for {@link KafkaDiagnosticsFailureEnricher}.
 *
 * <p>All options live under the {@code failure-enricher.kafka.*} namespace and are set in
 * {@code flink-conf.yaml} (or equivalent configuration file).
 *
 * <p>Arbitrary Kafka producer properties can be passed via the
 * {@code failure-enricher.kafka.producer.<kafka-property>} pass-through prefix, e.g.:
 *
 * <pre>
 *   failure-enricher.kafka.producer.security.protocol: SASL_SSL
 *   failure-enricher.kafka.producer.sasl.mechanism: PLAIN
 *   failure-enricher.kafka.producer.sasl.jaas.config: org.apache.kafka.common.security.plain.PlainLoginModule required ...
 * </pre>
 */
public final class KafkaDiagnosticsOptions {

    /** Prefix for pass-through Kafka producer properties. */
    public static final String KAFKA_PRODUCER_PASSTHROUGH_PREFIX =
            "failure-enricher.kafka.producer.";

    /**
     * Comma-separated list of Kafka bootstrap brokers.
     *
     * <p>Required — the enricher will throw at factory creation time if this is absent.
     */
    public static final ConfigOption<String> BOOTSTRAP_SERVERS =
            ConfigOptions.key("failure-enricher.kafka.bootstrap-servers")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Comma-separated list of Kafka bootstrap servers, e.g. 'broker1:9092,broker2:9092'."
                                    + " Required — the enricher will not start without this value.");

    /** Kafka topic to publish failure diagnostic events to. */
    public static final ConfigOption<String> TOPIC =
            ConfigOptions.key("failure-enricher.kafka.topic")
                    .stringType()
                    .defaultValue("flink-diagnostics")
                    .withDescription(
                            "Kafka topic to which failure diagnostic events are published."
                                    + " Defaults to 'flink-diagnostics'.");

    /**
     * Kafka producer {@code acks} setting.
     *
     * <p>{@code "1"} means the leader acknowledges the write; {@code "all"} waits for full ISR.
     */
    public static final ConfigOption<String> ACKS =
            ConfigOptions.key("failure-enricher.kafka.acks")
                    .stringType()
                    .defaultValue("1")
                    .withDescription(
                            "Kafka producer acks setting. '1' (default) or 'all' for stronger durability.");

    /** Number of retries for the Kafka producer before giving up on a send. */
    public static final ConfigOption<Integer> RETRIES =
            ConfigOptions.key("failure-enricher.kafka.retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Number of retries for the Kafka producer.");

    /** Producer linger time in milliseconds (batching window). */
    public static final ConfigOption<Long> LINGER_MS =
            ConfigOptions.key("failure-enricher.kafka.linger-ms")
                    .longType()
                    .defaultValue(100L)
                    .withDescription("Producer linger time in milliseconds.");

    /**
     * Maximum number of characters from the exception stack trace included in the JSON payload.
     *
     * <p>Very deep stack traces can produce messages that are large relative to typical Kafka
     * message-size limits. Traces longer than this limit are truncated with a {@code
     * ...[truncated]} suffix.
     */
    public static final ConfigOption<Integer> MAX_STACK_TRACE_LENGTH =
            ConfigOptions.key("failure-enricher.kafka.max-stack-trace-length")
                    .intType()
                    .defaultValue(4096)
                    .withDescription(
                            "Maximum character length of the stack trace included in the diagnostics"
                                    + " message. Traces exceeding this are truncated. Default: 4096.");

    // -------------------------------------------------------------------------
    //  SASL / AWS Secrets Manager — mirrors kafka_util.py get_basic_config()
    // -------------------------------------------------------------------------

    /**
     * AWS Secrets Manager secret name whose value is a JSON object with {@code username} and
     * {@code password} keys — the same secret format used by the PyFlink app's
     * {@code kafka_util.get_basic_config()}.
     *
     * <p>When set, the factory fetches the secret at startup and injects
     * {@code security.protocol}, {@code sasl.mechanism}, and {@code sasl.jaas.config} into
     * the Kafka producer properties automatically — no credentials in flink-conf.yaml.
     *
     * <p>Example prod value: {@code confluent_affirm-live-chrono-producer-client}
     */
    public static final ConfigOption<String> SASL_AWS_SECRET_NAME =
            ConfigOptions.key("failure-enricher.kafka.sasl.aws-secret-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "AWS Secrets Manager secret name containing a JSON object with"
                                    + " 'username' and 'password' keys for Kafka SASL authentication."
                                    + " Mirrors the secret format used by kafka_util.get_basic_config().");

    /**
     * AWS region used to contact Secrets Manager when fetching SASL credentials.
     * Defaults to {@code us-east-1} to match where Affirm's secrets live.
     */
    public static final ConfigOption<String> SASL_AWS_REGION =
            ConfigOptions.key("failure-enricher.kafka.sasl.aws-region")
                    .stringType()
                    .defaultValue("us-east-1")
                    .withDescription("AWS region for the Secrets Manager call. Default: us-east-1.");

    /**
     * Kafka {@code security.protocol} value injected when {@link #SASL_AWS_SECRET_NAME} is set.
     * Must match the broker's listener configuration (Confluent Cloud requires {@code SASL_SSL}).
     */
    public static final ConfigOption<String> SECURITY_PROTOCOL =
            ConfigOptions.key("failure-enricher.kafka.security-protocol")
                    .stringType()
                    .defaultValue("SASL_SSL")
                    .withDescription(
                            "Kafka security.protocol when SASL auth is used. Default: SASL_SSL.");

    /**
     * Kafka {@code sasl.mechanism} value injected when {@link #SASL_AWS_SECRET_NAME} is set.
     * Confluent Cloud uses {@code PLAIN}; MSK SCRAM clusters use {@code SCRAM-SHA-512}.
     */
    public static final ConfigOption<String> SASL_MECHANISM =
            ConfigOptions.key("failure-enricher.kafka.sasl-mechanism")
                    .stringType()
                    .defaultValue("PLAIN")
                    .withDescription(
                            "Kafka sasl.mechanism when SASL auth is used. Default: PLAIN.");

    private KafkaDiagnosticsOptions() {}
}
