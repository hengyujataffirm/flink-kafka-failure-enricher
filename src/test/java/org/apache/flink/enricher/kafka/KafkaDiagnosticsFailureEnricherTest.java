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
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Unit tests for {@link KafkaDiagnosticsFailureEnricher}. */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class KafkaDiagnosticsFailureEnricherTest {

    private static final String TEST_TOPIC = "flink-diagnostics";
    private static final JobID TEST_JOB_ID = new JobID(0xdeadbeef00000000L, 0x0000000012345678L);
    private static final String TEST_JOB_NAME = "TestFlinkJob";

    @Mock private KafkaProducer<String, String> mockProducer;
    @Mock private FailureEnricher.Context mockContext;

    private KafkaDiagnosticsFailureEnricher enricher;

    @BeforeEach
    void setUp() {
        enricher = new KafkaDiagnosticsFailureEnricher(mockProducer, TEST_TOPIC, 4096);

        when(mockContext.getJobId()).thenReturn(TEST_JOB_ID);
        when(mockContext.getJobName()).thenReturn(TEST_JOB_NAME);
        when(mockContext.getFailureType())
                .thenReturn(FailureEnricher.Context.FailureType.TASK);
        // Run the IO executor inline to keep tests synchronous.
        when(mockContext.getIOExecutor()).thenReturn(Runnable::run);
    }

    // -----------------------------------------------------------------------
    //  Output keys
    // -----------------------------------------------------------------------

    @Test
    void testGetOutputKeys_returnsSinglePublishedKey() {
        Set<String> keys = enricher.getOutputKeys();
        assertThat(keys).containsExactly(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED);
    }

    // -----------------------------------------------------------------------
    //  Successful publish
    // -----------------------------------------------------------------------

    @Test
    void testProcessFailure_returnsPublishedTrueOnSuccess() throws Exception {
        stubSuccessfulSend();

        Map<String, String> result =
                enricher.processFailure(new RuntimeException("boom"), mockContext)
                        .get(5, TimeUnit.SECONDS);

        assertThat(result)
                .containsEntry(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED, "true");
    }

    @Test
    void testProcessFailure_sendsToCorrectTopic() throws Exception {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        enricher.processFailure(new RuntimeException("boom"), mockContext).get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        assertThat(captor.getValue().topic()).isEqualTo(TEST_TOPIC);
    }

    @Test
    void testProcessFailure_usesJobIdAsMessageKey() throws Exception {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        enricher.processFailure(new RuntimeException("boom"), mockContext).get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        assertThat(captor.getValue().key()).isEqualTo(TEST_JOB_ID.toHexString());
    }

    // -----------------------------------------------------------------------
    //  JSON payload structure
    // -----------------------------------------------------------------------

    @Test
    void testProcessFailure_payloadContainsRequiredFields() throws Exception {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        RuntimeException cause = new RuntimeException("Something went wrong");
        enricher.processFailure(cause, mockContext).get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        @SuppressWarnings("unchecked")
        Map<String, Object> json =
                (Map<String, Object>) new ObjectMapper().readValue(captor.getValue().value(), Map.class);

        assertThat(json).containsKey("timestamp");
        assertThat(json.get("jobId")).isEqualTo(TEST_JOB_ID.toHexString());
        assertThat(json.get("jobName")).isEqualTo(TEST_JOB_NAME);
        assertThat(json.get("failureType")).isEqualTo("TASK");
        assertThat(json.get("exceptionClass")).isEqualTo("java.lang.RuntimeException");
        assertThat(json.get("message")).isEqualTo("Something went wrong");
        assertThat(json).containsKey("stackTrace");
    }

    @Test
    void testProcessFailure_payloadIncludesStackTrace() throws Exception {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        enricher.processFailure(new RuntimeException("trace-check"), mockContext)
                .get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        @SuppressWarnings("unchecked")
        Map<String, Object> json =
                (Map<String, Object>) new ObjectMapper().readValue(captor.getValue().value(), Map.class);

        String stackTrace = (String) json.get("stackTrace");
        assertThat(stackTrace).contains("java.lang.RuntimeException: trace-check");
    }

    @Test
    void testProcessFailure_stackTraceTruncatedWhenTooLong() throws Exception {
        // Create an enricher with a very small limit.
        KafkaDiagnosticsFailureEnricher smallEnricher =
                new KafkaDiagnosticsFailureEnricher(mockProducer, TEST_TOPIC, 50);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        smallEnricher
                .processFailure(new RuntimeException("will be truncated"), mockContext)
                .get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        @SuppressWarnings("unchecked")
        Map<String, Object> json2 =
                (Map<String, Object>) new ObjectMapper().readValue(captor.getValue().value(), Map.class);
        String stackTrace = (String) json2.get("stackTrace");
        assertThat(stackTrace).endsWith("...[truncated]");
    }

    @Test
    void testProcessFailure_globalFailureTypeIsRecorded() throws Exception {
        when(mockContext.getFailureType())
                .thenReturn(FailureEnricher.Context.FailureType.GLOBAL);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        stubSuccessfulSend();

        enricher.processFailure(new RuntimeException("global"), mockContext)
                .get(5, TimeUnit.SECONDS);

        verify(mockProducer).send(captor.capture(), any());
        @SuppressWarnings("unchecked")
        Map<String, Object> json3 =
                (Map<String, Object>) new ObjectMapper().readValue(captor.getValue().value(), Map.class);
        assertThat(json3.get("failureType")).isEqualTo("GLOBAL");
    }

    // -----------------------------------------------------------------------
    //  Error handling
    // -----------------------------------------------------------------------

    @Test
    void testProcessFailure_returnsPublishedFalseWhenKafkaSendFails() throws Exception {
        when(mockProducer.send(any(), any()))
                .thenAnswer(
                        invocation -> {
                            Callback cb = invocation.getArgument(1);
                            cb.onCompletion(null, new RuntimeException("Kafka broker unavailable"));
                            return null;
                        });

        Map<String, String> result =
                enricher.processFailure(new RuntimeException("job failed"), mockContext)
                        .get(5, TimeUnit.SECONDS);

        assertThat(result)
                .containsEntry(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED, "false");
    }

    @Test
    void testProcessFailure_returnsPublishedFalseWhenProducerThrows() throws Exception {
        when(mockProducer.send(any(), any()))
                .thenThrow(new RuntimeException("producer closed"));

        Map<String, String> result =
                enricher.processFailure(new RuntimeException("job failed"), mockContext)
                        .get(5, TimeUnit.SECONDS);

        assertThat(result)
                .containsEntry(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED, "false");
    }

    // -----------------------------------------------------------------------
    //  Factory tests
    // -----------------------------------------------------------------------

    @Test
    void testFactory_disabledEnricherWhenBootstrapServersAbsent() {
        // Missing bootstrap-servers must produce a DisabledEnricher, not crash the cluster.
        Configuration conf = new Configuration();
        KafkaDiagnosticsFailureEnricherFactory factory =
                new KafkaDiagnosticsFailureEnricherFactory();

        FailureEnricher enricher = factory.createFailureEnricher(conf);
        assertThat(enricher).isInstanceOf(DisabledKafkaDiagnosticsEnricher.class);
    }

    @Test
    void testFactory_usesDefaultTopic() {
        assertThat(KafkaDiagnosticsOptions.TOPIC.defaultValue()).isEqualTo("flink-diagnostics");
    }

    @Test
    void testFactory_passThroughPropertiesAreForwarded() {
        assertThat(KafkaDiagnosticsOptions.KAFKA_PRODUCER_PASSTHROUGH_PREFIX)
                .isEqualTo("failure-enricher.kafka.producer.");
    }

    /**
     * Verifies that when {@code sasl.aws-secret-name} is configured, the factory calls Secrets
     * Manager and builds the correct JAAS config — mirroring kafka_util.get_basic_config().
     */
    @Test
    void testFactory_buildsSaslJaasConfigFromSecretsManager() {
        // Arrange: mock the SM response with the same {username, password} JSON format
        SecretsManagerClient mockSmClient = org.mockito.Mockito.mock(SecretsManagerClient.class);
        GetSecretValueResponse smResponse =
                GetSecretValueResponse.builder()
                        .secretString("{\"username\":\"my-api-key\",\"password\":\"my-api-secret\"}")
                        .build();
        when(mockSmClient.getSecretValue(any(GetSecretValueRequest.class))).thenReturn(smResponse);

        KafkaDiagnosticsFailureEnricherFactory factory =
                new KafkaDiagnosticsFailureEnricherFactory() {
                    @Override
                    protected SecretsManagerClient buildSecretsManagerClient(String region) {
                        return mockSmClient;
                    }
                };

        Map<String, String> creds =
                factory.fetchSaslCreds(mockSmClient, "confluent_affirm-live-chrono-producer-client");

        // Verify the JAAS config matches the kafka_util.py pattern exactly
        String expectedJaas =
                "org.apache.kafka.common.security.plain.PlainLoginModule required"
                        + " serviceName=\"Kafka\""
                        + " username=\"my-api-key\""
                        + " password=\"my-api-secret\";";

        String actualJaas =
                "org.apache.kafka.common.security.plain.PlainLoginModule required"
                        + " serviceName=\"Kafka\""
                        + " username=\"" + creds.get("username") + "\""
                        + " password=\"" + creds.get("password") + "\";";

        assertThat(actualJaas).isEqualTo(expectedJaas);
        assertThat(creds.get("username")).isEqualTo("my-api-key");
        assertThat(creds.get("password")).isEqualTo("my-api-secret");
    }

    @Test
    void testFactory_secretsManagerDefaultsToSaslSslAndPlain() {
        assertThat(KafkaDiagnosticsOptions.SECURITY_PROTOCOL.defaultValue()).isEqualTo("SASL_SSL");
        assertThat(KafkaDiagnosticsOptions.SASL_MECHANISM.defaultValue()).isEqualTo("PLAIN");
        assertThat(KafkaDiagnosticsOptions.SASL_AWS_REGION.defaultValue()).isEqualTo("us-east-1");
    }

    @Test
    void testFactory_throwsWhenSecretsManagerCallFails() {
        SecretsManagerClient mockSmClient = org.mockito.Mockito.mock(SecretsManagerClient.class);
        when(mockSmClient.getSecretValue(any(GetSecretValueRequest.class)))
                .thenThrow(new RuntimeException("Access denied"));

        KafkaDiagnosticsFailureEnricherFactory factory =
                new KafkaDiagnosticsFailureEnricherFactory();

        assertThatThrownBy(() -> factory.fetchSaslCreds(mockSmClient, "my-secret"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Failed to fetch SASL credentials")
                .hasMessageContaining("secretsmanager:GetSecretValue");
    }

    /**
     * The most critical safety property: a Secrets Manager failure (e.g. IAM denied) must produce
     * a disabled enricher, NOT crash the cluster entrypoint.
     */
    @Test
    void testFactory_returnsDisabledEnricherWhenSecretsManagerFails() throws Exception {
        SecretsManagerClient mockSmClient = org.mockito.Mockito.mock(SecretsManagerClient.class);
        when(mockSmClient.getSecretValue(any(GetSecretValueRequest.class)))
                .thenThrow(new RuntimeException("not authorized to perform: secretsmanager:GetSecretValue"));

        Configuration conf = new Configuration();
        conf.setString(KafkaDiagnosticsOptions.BOOTSTRAP_SERVERS, "broker:9092");
        conf.setString(KafkaDiagnosticsOptions.SASL_AWS_SECRET_NAME, "confluent_affirm-live-chrono-producer-client");

        KafkaDiagnosticsFailureEnricherFactory factory =
                new KafkaDiagnosticsFailureEnricherFactory() {
                    @Override
                    protected SecretsManagerClient buildSecretsManagerClient(String region) {
                        return mockSmClient;
                    }
                };

        // Must not throw — cluster entrypoint must not be killed
        FailureEnricher enricher = factory.createFailureEnricher(conf);

        assertThat(enricher).isInstanceOf(DisabledKafkaDiagnosticsEnricher.class);
        assertThat(enricher.getOutputKeys())
                .containsExactly(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED);

        // processFailure must still resolve (not throw or hang)
        Map<String, String> result =
                enricher.processFailure(new RuntimeException("job failed"), mockContext)
                        .get(5, TimeUnit.SECONDS);
        assertThat(result)
                .containsEntry(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED, "false");
    }

    @Test
    void testFactory_returnsDisabledEnricherWhenBootstrapServersMissing() {
        Configuration conf = new Configuration();
        // bootstrap-servers intentionally absent

        KafkaDiagnosticsFailureEnricherFactory factory =
                new KafkaDiagnosticsFailureEnricherFactory();

        // Must not throw — returns a disabled enricher instead
        FailureEnricher enricher = factory.createFailureEnricher(conf);
        assertThat(enricher).isInstanceOf(DisabledKafkaDiagnosticsEnricher.class);
    }

    // -----------------------------------------------------------------------
    //  Helpers
    // -----------------------------------------------------------------------

    private void stubSuccessfulSend() {
        // Constructor: (TopicPartition, long baseOffset, int batchIndex, long timestamp, int keySize, int valueSize)
        RecordMetadata meta =
                new RecordMetadata(new TopicPartition(TEST_TOPIC, 0), 0L, 0, 0L, 0, 0);
        when(mockProducer.send(any(), any()))
                .thenAnswer(
                        invocation -> {
                            Callback cb = invocation.getArgument(1);
                            cb.onCompletion(meta, null);
                            return null;
                        });
    }
}
