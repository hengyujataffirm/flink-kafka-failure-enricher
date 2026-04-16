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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.failure.FailureEnricher;
import org.apache.flink.core.failure.FailureEnricherFactory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleWithWebIdentityRequest;
import software.amazon.awssdk.services.sts.model.Credentials;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Properties;

/**
 * Factory for {@link KafkaDiagnosticsFailureEnricher}.
 *
 * <p>Mirrors the authentication approach of the PyFlink app's {@code kafka_util.get_basic_config()}:
 * SASL credentials are fetched at startup from <strong>AWS Secrets Manager</strong> rather than
 * being placed in plain text in {@code flink-conf.yaml}. The secret must be a JSON object with
 * {@code username} and {@code password} fields — the same format used by the Python app.
 *
 * <p>The generated {@code sasl.jaas.config} uses the standard (non-shaded) PlainLoginModule path
 * because the enricher bundles its own {@code kafka-clients} in an isolated plugin ClassLoader:
 * <pre>
 *   org.apache.kafka.common.security.plain.PlainLoginModule required
 *     serviceName="Kafka" username="..." password="...";
 * </pre>
 *
 * <h3>Minimal flink-conf.yaml (Confluent Cloud)</h3>
 * <pre>
 * jobmanager.failure-enrichers: org.apache.flink.enricher.kafka.KafkaDiagnosticsFailureEnricher
 * failure-enricher.kafka.bootstrap-servers: lkc-xxx.us-east-1.aws.glb.confluent.cloud:9092
 * failure-enricher.kafka.sasl.aws-secret-name: confluent_affirm-live-chrono-producer-client
 * </pre>
 *
 * <p>The {@code security-protocol} (default {@code SASL_SSL}) and {@code sasl-mechanism}
 * (default {@code PLAIN}) match Confluent Cloud and can be overridden if needed.
 *
 * <h3>Pass-through escape hatch</h3>
 * Any Flink config key with prefix {@value KafkaDiagnosticsOptions#KAFKA_PRODUCER_PASSTHROUGH_PREFIX}
 * is forwarded directly to the Kafka producer. Pass-through values override secrets-derived values,
 * allowing per-environment overrides without changing code.
 */
public class KafkaDiagnosticsFailureEnricherFactory implements FailureEnricherFactory {

    private static final Logger LOG =
            LoggerFactory.getLogger(KafkaDiagnosticsFailureEnricherFactory.class);

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, String>> STRING_MAP =
            new TypeReference<Map<String, String>>() {};

    @Override
    public FailureEnricher createFailureEnricher(Configuration conf) {
        String topic = conf.get(KafkaDiagnosticsOptions.TOPIC);
        int maxStackTraceLength = conf.get(KafkaDiagnosticsOptions.MAX_STACK_TRACE_LENGTH);

        // IMPORTANT: never let initialization failures crash the cluster entrypoint.
        // If Secrets Manager is unreachable or IAM permissions are missing, the enricher
        // degrades to a no-op that logs the reason — failures are still tracked by Flink,
        // just not forwarded to Kafka.
        try {
            Properties kafkaProps = buildKafkaProperties(conf);

            LOG.info(
                    "Creating KafkaDiagnosticsFailureEnricher — topic='{}', bootstrap.servers='{}'",
                    topic,
                    kafkaProps.getProperty("bootstrap.servers", "<not set>"));

            KafkaProducer<String, String> producer =
                    new KafkaProducer<>(kafkaProps, new StringSerializer(), new StringSerializer());

            return new KafkaDiagnosticsFailureEnricher(producer, topic, maxStackTraceLength);

        } catch (Exception e) {
            LOG.error(
                    "KafkaDiagnosticsFailureEnricher could not be initialized — "
                            + "enricher is DISABLED for this session. "
                            + "Failures will NOT be forwarded to Kafka topic '{}'. "
                            + "Cause: {}",
                    topic,
                    e.getMessage(),
                    e);
            return new DisabledKafkaDiagnosticsEnricher(e.getMessage());
        }
    }

    // -----------------------------------------------------------------------
    //  Internal helpers
    // -----------------------------------------------------------------------

    /**
     * Builds Kafka {@link Properties} from the Flink {@link Configuration}.
     *
     * <p>Order of precedence (highest wins):
     * <ol>
     *   <li>Pass-through keys under
     *       {@value KafkaDiagnosticsOptions#KAFKA_PRODUCER_PASSTHROUGH_PREFIX}
     *   <li>SASL properties derived from AWS Secrets Manager (when
     *       {@link KafkaDiagnosticsOptions#SASL_AWS_SECRET_NAME} is set)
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

        // --- SASL via AWS Secrets Manager (mirrors kafka_util.get_basic_config) ---
        String secretName = conf.get(KafkaDiagnosticsOptions.SASL_AWS_SECRET_NAME);
        if (secretName != null && !secretName.trim().isEmpty()) {
            String region = conf.get(KafkaDiagnosticsOptions.SASL_AWS_REGION);
            String mechanism = conf.get(KafkaDiagnosticsOptions.SASL_MECHANISM);
            String securityProtocol = conf.get(KafkaDiagnosticsOptions.SECURITY_PROTOCOL);

            LOG.info(
                    "Fetching SASL credentials from AWS Secrets Manager — secret='{}', region='{}'",
                    secretName,
                    region);

            Map<String, String> saslCreds = fetchSaslCreds(buildSecretsManagerClient(region), secretName);

            // Match the jaas.config format from kafka_util.py:
            //   PlainLoginModule required serviceName="Kafka" username="..." password="...";
            // We use the standard (non-shaded) path because the enricher's plugin ClassLoader
            // contains its own bundled kafka-clients — unlike flink-connector-kafka which needs
            // the shaded org.apache.flink.kafka.shaded.* path.
            String loginModule = "org.apache.kafka.common.security.plain.PlainLoginModule";
            String jaasConfig =
                    loginModule
                            + " required"
                            + " serviceName=\"Kafka\""
                            + " username=\"" + saslCreds.get("username") + "\""
                            + " password=\"" + saslCreds.get("password") + "\";";

            props.setProperty("security.protocol", securityProtocol);
            props.setProperty("sasl.mechanism", mechanism);
            props.setProperty("sasl.jaas.config", jaasConfig);

            LOG.info(
                    "SASL configured — protocol='{}', mechanism='{}', username='{}' (password redacted)",
                    securityProtocol,
                    mechanism,
                    saslCreds.get("username"));
        }

        // --- Pass-through: strip prefix and forward directly to Kafka (highest precedence) ---
        String prefix = KafkaDiagnosticsOptions.KAFKA_PRODUCER_PASSTHROUGH_PREFIX;
        conf.toMap()
                .forEach(
                        (key, value) -> {
                            if (key.startsWith(prefix)) {
                                String kafkaKey = key.substring(prefix.length());
                                props.setProperty(kafkaKey, value);
                                boolean sensitive =
                                        kafkaKey.contains("password")
                                                || kafkaKey.contains("secret")
                                                || kafkaKey.contains("jaas");
                                LOG.debug(
                                        "Kafka producer pass-through: '{}' = '{}'",
                                        kafkaKey,
                                        sensitive ? "***" : value);
                            }
                        });

        return props;
    }

    /**
     * Fetches SASL credentials from AWS Secrets Manager.
     *
     * <p>The secret must be a JSON object with {@code username} and {@code password} string fields,
     * matching the format produced by Affirm's Confluent Cloud API key secrets — the same format
     * that {@code kafka_util.get_sasl_creds()} in the PyFlink app expects.
     *
     * @param client pre-built Secrets Manager client (injectable for testing)
     * @param secretName AWS Secrets Manager secret identifier
     * @return map with at least {@code username} and {@code password} keys
     */
    Map<String, String> fetchSaslCreds(SecretsManagerClient client, String secretName) {
        try {
            GetSecretValueResponse response =
                    client.getSecretValue(
                            GetSecretValueRequest.builder().secretId(secretName).build());
            return OBJECT_MAPPER.readValue(response.secretString(), STRING_MAP);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to fetch SASL credentials from AWS Secrets Manager"
                            + " (secret='"
                            + secretName
                            + "'). Ensure the JobManager's IAM role has"
                            + " secretsmanager:GetSecretValue permission on this secret.",
                    e);
        } finally {
            client.close();
        }
    }

    /**
     * Builds an AWS Secrets Manager client, explicitly using IRSA when the standard Kubernetes
     * env vars ({@code AWS_ROLE_ARN} + {@code AWS_WEB_IDENTITY_TOKEN_FILE}) are present.
     *
     * <h3>Why not just use DefaultCredentialsProvider?</h3>
     * The Maven Shade Plugin relocates bytecode class references (e.g.
     * {@code software.amazon.awssdk.services.sts.StsClient} → {@code shaded.software.amazon...})
     * but does <em>not</em> rewrite string literals used in {@code Class.forName()} calls.
     * {@code DefaultCredentialsProvider} checks for STS availability via a string-based lookup;
     * after shading that lookup fails with {@code ClassNotFoundException}, so IRSA is silently
     * skipped and the credential chain falls through to EC2 instance metadata — picking up the
     * Karpenter node role instead of the pod's IRSA role.
     *
     * <p>The fix: explicitly instantiate {@link WebIdentityTokenFileCredentialsProvider} with a
     * hand-built {@link StsClient}. These are direct bytecode references that the shade plugin
     * <em>does</em> relocate correctly, so the shaded STS client is found and the
     * {@code AssumeRoleWithWebIdentity} call succeeds.
     *
     * <p>Protected to allow injection of a mock client in unit tests.
     */
    protected SecretsManagerClient buildSecretsManagerClient(String region) {
        String roleArn = System.getenv("AWS_ROLE_ARN");
        String tokenFile = System.getenv("AWS_WEB_IDENTITY_TOKEN_FILE");

        AwsCredentialsProvider credentialsProvider;
        if (roleArn != null && !roleArn.isEmpty()
                && tokenFile != null && !tokenFile.isEmpty()) {
            // IRSA is configured on this pod. Manually call AssumeRoleWithWebIdentity using
            // an explicit StsClient (direct bytecode reference — relocated by shade plugin).
            //
            // We cannot use DefaultCredentialsProvider here because it checks for the STS
            // class via Class.forName("software.amazon.awssdk.services.sts.StsClient") — a
            // string literal that the shade plugin does NOT rewrite — causing ClassNotFoundException,
            // IRSA to be silently skipped, and the credential chain to fall through to EC2 IMDS
            // (the Karpenter node role). Calling StsClient directly avoids this lookup entirely.
            //
            // AssumeRoleWithWebIdentity does not require pre-existing AWS credentials; the
            // OIDC web-identity token from the pod's service account is the proof of identity.
            // We use AnonymousCredentialsProvider to make that explicit.
            //
            // Since Secrets Manager is called only once at factory startup, static temporary
            // credentials (valid 1 h by default) are sufficient.
            LOG.info(
                    "IRSA env vars detected (AWS_ROLE_ARN='{}'). Calling "
                            + "AssumeRoleWithWebIdentity directly with explicit StsClient.",
                    roleArn);
            StsClient stsClient =
                    StsClient.builder()
                            .region(Region.of(region))
                            .credentialsProvider(AnonymousCredentialsProvider.create())
                            .httpClientBuilder(ApacheHttpClient.builder())
                            .build();
            try {
                String webIdentityToken =
                        new String(Files.readAllBytes(Paths.get(tokenFile)));
                Credentials stsCreds =
                        stsClient
                                .assumeRoleWithWebIdentity(
                                        AssumeRoleWithWebIdentityRequest.builder()
                                                .roleArn(roleArn)
                                                .roleSessionName("flink-kafka-enricher")
                                                .webIdentityToken(webIdentityToken)
                                                .build())
                                .credentials();
                credentialsProvider =
                        StaticCredentialsProvider.create(
                                AwsSessionCredentials.create(
                                        stsCreds.accessKeyId(),
                                        stsCreds.secretAccessKey(),
                                        stsCreds.sessionToken()));
                LOG.info("AssumeRoleWithWebIdentity succeeded — using IRSA credentials.");
            } catch (java.io.IOException e) {
                throw new RuntimeException(
                        "Failed to read web identity token file: " + tokenFile, e);
            } finally {
                stsClient.close();
            }
        } else {
            LOG.info(
                    "IRSA env vars not set. Using DefaultCredentialsProvider "
                            + "(will use EC2 instance metadata if no other credentials are configured).");
            credentialsProvider = DefaultCredentialsProvider.create();
        }

        return SecretsManagerClient.builder()
                .region(Region.of(region))
                .credentialsProvider(credentialsProvider)
                .httpClientBuilder(ApacheHttpClient.builder())
                .build();
    }
}
