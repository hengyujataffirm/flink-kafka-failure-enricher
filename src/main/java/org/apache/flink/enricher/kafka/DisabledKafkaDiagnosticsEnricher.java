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

import org.apache.flink.core.failure.FailureEnricher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * A no-op {@link FailureEnricher} returned by {@link KafkaDiagnosticsFailureEnricherFactory} when
 * initialization fails (e.g. IAM permission denied on Secrets Manager, missing bootstrap-servers).
 *
 * <p>This prevents a misconfigured enricher from crashing the Flink cluster entrypoint. Every call
 * to {@link #processFailure} immediately resolves with
 * {@code {kafka-diagnostics-published: "false"}} and logs a WARN so the problem is visible without
 * being fatal.
 */
class DisabledKafkaDiagnosticsEnricher implements FailureEnricher {

    private static final Logger LOG =
            LoggerFactory.getLogger(DisabledKafkaDiagnosticsEnricher.class);

    private final String initErrorMessage;

    DisabledKafkaDiagnosticsEnricher(String initErrorMessage) {
        this.initErrorMessage = initErrorMessage;
    }

    @Override
    public Set<String> getOutputKeys() {
        return Collections.singleton(KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED);
    }

    @Override
    public CompletableFuture<Map<String, String>> processFailure(
            Throwable cause, Context context) {
        LOG.warn(
                "KafkaDiagnosticsFailureEnricher is disabled — failure from job '{}' will NOT "
                        + "be forwarded to Kafka. Init error was: {}",
                context.getJobName(),
                initErrorMessage);
        return CompletableFuture.completedFuture(
                Collections.singletonMap(
                        KafkaDiagnosticsFailureEnricher.OUTPUT_KEY_PUBLISHED, "false"));
    }
}
