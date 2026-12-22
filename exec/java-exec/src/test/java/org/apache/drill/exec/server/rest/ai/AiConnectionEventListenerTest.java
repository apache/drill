/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.drill.exec.server.rest.ai;

import ch.qos.logback.classic.Level;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.SocketPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Drillbit-log record of AI connections: one WARN naming the failed step for each failed
 * call, and step-by-step DEBUG lines when asked for.
 */
public class AiConnectionEventListenerTest {

  private static final String API_KEY = "sk-test-0123456789abcdefghijklmnop";

  private MockWebServer server;

  @BeforeEach
  public void setUp() throws IOException {
    server = new MockWebServer();
    server.start();
  }

  @AfterEach
  public void tearDown() throws IOException {
    server.shutdown();
  }

  private static LlmConfig config() {
    LlmConfig config = new LlmConfig();
    config.setApiKey(API_KEY);
    return config;
  }

  private static void call(LlmConfig config, String url) throws Exception {
    OkHttpClient client = HttpClientFactory.createClient(config);
    try (Response response = client.newCall(new Request.Builder().url(url).build()).execute()) {
      response.body().string();
    }
  }

  @Test
  public void refusedConnectionIsLoggedAsTcpConnectFailure() throws Exception {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    try (CapturedLogs logs = new CapturedLogs(AiConnectionEventListener.class, Level.INFO)) {
      assertThrows(IOException.class, () -> call(config(), "http://127.0.0.1:" + closedPort + "/v1/chat"));

      List<String> warnings = logs.at(Level.WARN);
      assertEquals(1, warnings.size(), logs.all());
      String line = warnings.get(0);
      assertTrue(line.contains("failed during TCP connect"), line);
      assertTrue(line.contains("127.0.0.1:" + closedPort), line);
      assertTrue(line.contains("proxy DIRECT"), line);
      assertTrue(line.contains("ConnectException"), line);
      assertTrue(line.contains("nothing accepted the connection"), line);
      assertTrue(logs.at(Level.DEBUG).isEmpty(), "DEBUG lines must not appear at INFO");
    }
  }

  @Test
  public void readTimeoutIsLoggedAsWaitingForResponse() throws Exception {
    server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
    LlmConfig config = config();
    config.setReadTimeoutSeconds(1);
    try (CapturedLogs logs = new CapturedLogs(AiConnectionEventListener.class, Level.INFO)) {
      assertThrows(IOException.class, () -> call(config, server.url("/v1/chat").toString()));

      String line = logs.at(Level.WARN).get(0);
      assertTrue(line.contains("failed during waiting for the response headers"), line);
      assertTrue(line.contains("read timeout"), line);
    }
  }

  @Test
  public void unresolvableHostIsLoggedAsDnsFailure() throws Exception {
    // .invalid is reserved and never resolves (RFC 6761).
    try (CapturedLogs logs = new CapturedLogs(AiConnectionEventListener.class, Level.INFO)) {
      assertThrows(IOException.class, () -> call(config(), "https://ai-gateway.invalid/v1/chat"));

      String line = logs.at(Level.WARN).get(0);
      assertTrue(line.contains("failed during DNS lookup"), line);
      assertTrue(line.contains("cannot resolve"), line);
    }
  }

  @Test
  public void debugLogsEveryStepAndASummary() throws Exception {
    server.enqueue(new MockResponse().setBody("{}").setHeader("Content-Type", "application/json"));
    try (CapturedLogs logs = new CapturedLogs(AiConnectionEventListener.class, Level.DEBUG)) {
      call(config(), server.url("/v1/models").toString());

      String all = logs.all();
      assertTrue(logs.at(Level.WARN).isEmpty(), all);
      assertTrue(all.contains("connecting to"), all);
      assertTrue(all.contains("HTTP 200"), all);
      assertTrue(all.matches("(?s).*ai-call-\\d+ done GET .*/v1/models: HTTP 200 in \\d+ ms.*"), all);
    }
  }

  @Test
  public void secretsInTheUrlAreMasked() throws Exception {
    int closedPort;
    try (ServerSocket socket = new ServerSocket(0)) {
      closedPort = socket.getLocalPort();
    }
    try (CapturedLogs logs = new CapturedLogs(AiConnectionEventListener.class, Level.DEBUG)) {
      assertThrows(IOException.class, () ->
          call(config(), "http://127.0.0.1:" + closedPort + "/v1/chat?api_key=" + API_KEY));

      String all = logs.all();
      assertFalse(all.contains(API_KEY), all);
      // The fingerprint, URL-encoded because it sits in the query string.
      assertTrue(all.contains("api_key=sk-t%E2%80%A6mnop"), all);
    }
  }

  @Test
  public void hintRecognizesCommonTlsFailures() {
    assertTrue(AiConnectionEventListener.hint(AiConnectionEventListener.Phase.TLS,
        new javax.net.ssl.SSLHandshakeException("PKIX path building failed"))
        .contains("not trusted"));
    assertTrue(AiConnectionEventListener.hint(AiConnectionEventListener.Phase.TLS,
        new javax.net.ssl.SSLHandshakeException("No subject alternative DNS name matching x found"))
        .contains("does not match the host name"));
    assertTrue(AiConnectionEventListener.hint(AiConnectionEventListener.Phase.CONNECT,
        new IOException("Failed to authenticate with proxy"))
        .contains("proxy rejected the credentials"));
  }
}
