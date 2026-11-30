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

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the Prospector debug capture: secret masking, what an exchange records, and that
 * nothing is captured with debug mode off.
 */
public class AiHttpTraceTest {

  private static final String TOKEN = "tok-0123456789abcdefghijklmnop";
  private static final String API_KEY = "sk-live-ABCDEFGHIJKLMNOPQRSTUVWXYZ";

  private MockWebServer server;

  @BeforeEach
  public void setUp() throws Exception {
    server = new MockWebServer();
    server.start();
  }

  @AfterEach
  public void tearDown() throws Exception {
    server.shutdown();
  }

  private LlmConfig oauthConfig() {
    LlmConfig config = new LlmConfig();
    config.setProvider("oauth2");
    config.setModel("gpt-4o");
    config.setApiEndpoint(server.url("/v1").toString());
    config.setAuthUrl(server.url("/token").toString());
    config.setConsumerKey("my-consumer");
    config.setConsumerSecret("consumer-secret-value-1234");
    config.setApiKey(API_KEY);
    config.setDebugMode(true);
    return config;
  }

  private static String header(List<AiHttpExchange.Header> headers, String name) {
    return headers.stream().filter(h -> h.name.equalsIgnoreCase(name))
        .map(h -> h.value).findFirst().orElse(null);
  }

  // ---- SecretMasker ----

  @Test
  public void fingerprintShowsEndsLengthAndHashButNotTheSecret() {
    String fp = SecretMasker.fingerprint(API_KEY);
    assertTrue(fp.startsWith("sk-l…WXYZ [" + API_KEY.length() + " chars, sha256:"), fp);
    assertFalse(fp.contains("ABCDEFGHIJ"), fp);
    assertEquals("[REDACTED 5 chars]", SecretMasker.fingerprint("short"));
  }

  @Test
  public void basicAuthShowsUsernameButMasksPassword() {
    SecretMasker masker = new SecretMasker(new LlmConfig());
    String basic = "Basic " + Base64.getEncoder().encodeToString(
        "my-consumer:consumer-secret-value-1234".getBytes(StandardCharsets.UTF_8));
    String masked = masker.header("Authorization", basic);
    assertTrue(masked.startsWith("Basic <decoded> my-consumer:cons…1234"), masked);
    assertFalse(masked.contains("secret-value"), masked);
  }

  @Test
  public void masksKnownSecretsAnywhereAndPasswordsCompletely() {
    LlmConfig config = new LlmConfig();
    config.setApiKey(API_KEY);
    config.setProxyPassword("hunter2-proxy");
    SecretMasker masker = new SecretMasker(config);

    assertFalse(masker.body("{\"key\":\"" + API_KEY + "\"}").contains(API_KEY));
    assertEquals("pw=[REDACTED 13 chars]", masker.scrub("pw=hunter2-proxy"));
    // Header names that look sensitive are masked even if the value is unknown.
    assertFalse(masker.header("Ocp-Apim-Subscription-Key", "abcdefghijklmnopqrstuvwxyz")
        .contains("ghijklmnop"));
    assertEquals("application/json", masker.header("Content-Type", "application/json"));
  }

  @Test
  public void masksTokenFieldsInJsonAndFormBodies() {
    SecretMasker masker = new SecretMasker(new LlmConfig());
    String json = masker.body("{\"access_token\":\"" + TOKEN + "\",\"expires_in\":3600}");
    assertFalse(json.contains(TOKEN), json);
    assertTrue(json.contains("\"expires_in\":3600"), json);
    String form = masker.body("grant_type=client_credentials&client_secret=abcdefghijklmnopqrstuvwxyz");
    assertFalse(form.contains("ghijklmnop"), form);
    assertTrue(form.startsWith("grant_type=client_credentials&client_secret="), form);
  }

  // ---- Capture ----

  @Test
  public void capturesTokenCallAndChatCallWithSecretsMasked() throws Exception {
    server.enqueue(new MockResponse().setResponseCode(200)
        .addHeader("Content-Type", "application/json")
        .setBody("{\"access_token\":\"" + TOKEN + "\",\"expires_in\":3600}"));
    server.enqueue(new MockResponse().setResponseCode(200)
        .addHeader("Content-Type", "text/event-stream")
        .setBody("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n"
            + "data: [DONE]\n\n"));

    List<AiHttpExchange> captured;
    try (AiHttpTraceLog.Scope trace = AiHttpTraceLog.open("chat")) {
      new OAuth2GatewayProvider().streamChatCompletion(oauthConfig(),
          List.of(ChatMessage.user("hello there")), List.of(), new ByteArrayOutputStream(), null);
      captured = trace.exchanges();
    }

    assertEquals(2, captured.size());
    AiHttpExchange token = captured.get(0);
    assertEquals("chat", token.label);
    assertEquals(Integer.valueOf(200), token.status);
    assertTrue(header(token.requestHeaders, "Authorization").contains("my-consumer:"));
    assertFalse(token.responseBody.contains(TOKEN), token.responseBody);

    AiHttpExchange chat = captured.get(1);
    assertTrue(chat.url.endsWith("/chat/completions"), chat.url);
    assertTrue(chat.requestBody.contains("hello there"), chat.requestBody);
    assertTrue(chat.requestBody.contains("\"stream\":true"), chat.requestBody);
    String auth = header(chat.requestHeaders, "Authorization");
    assertTrue(auth.startsWith("Bearer tok-…mnop"), auth);
    assertFalse(header(chat.requestHeaders, "api-key").contains("GHIJKLMNOP"));
    // Wire-level hop: headers OkHttp adds, plus how the connection was made.
    assertEquals(1, chat.hops.size());
    assertNotNull(header(chat.hops.get(0).headers, "Host"));
    assertEquals("DIRECT", chat.hops.get(0).proxy);
    assertTrue(chat.responseBody.startsWith("(streaming response"), chat.responseBody);
    assertTrue(chat.clientSettings.get("proxy").startsWith("none"));
  }

  @Test
  public void capturesErrorBodyAndLabelsTheProviderAsTheFailingSide() throws Exception {
    server.enqueue(new MockResponse().setResponseCode(401)
        .addHeader("Content-Type", "application/json")
        .addHeader("WWW-Authenticate", "Bearer error=\"invalid_token\"")
        .setBody("{\"error\":{\"message\":\"Invalid API key\"}}"));
    LlmConfig config = new LlmConfig();
    config.setApiEndpoint(server.url("/v1").toString());
    config.setModel("gpt-4o");
    config.setApiKey(API_KEY);
    config.setDebugMode(true);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    List<AiHttpExchange> captured;
    try (AiHttpTraceLog.Scope trace = AiHttpTraceLog.open("chat")) {
      new OpenAiCompatibleProvider().streamChatCompletion(config,
          List.of(ChatMessage.user("hi")), List.of(), out, null);
      captured = trace.exchanges();
    }

    AiHttpExchange ex = captured.get(0);
    assertEquals(Integer.valueOf(401), ex.status);
    assertTrue(ex.responseBody.contains("Invalid API key"), ex.responseBody);
    assertNotNull(header(ex.responseHeaders, "WWW-Authenticate"));
    String sse = out.toString(StandardCharsets.UTF_8);
    assertTrue(sse.contains("The AI provider returned HTTP 401"), sse);
    assertTrue(sse.contains("Recent AI requests"), sse);
  }

  @Test
  public void recordsTheExceptionWhenTheEndpointIsUnreachable() throws Exception {
    String url = server.url("/v1").toString();
    server.shutdown();
    LlmConfig config = new LlmConfig();
    config.setApiEndpoint(url);
    config.setModel("gpt-4o");
    config.setApiKey(API_KEY);
    config.setDebugMode(true);

    ValidationResult result;
    List<AiHttpExchange> captured;
    try (AiHttpTraceLog.Scope trace = AiHttpTraceLog.open("test")) {
      result = new OpenAiCompatibleProvider().validateConfig(config);
      captured = trace.exchanges();
    }
    assertFalse(result.isSuccess());
    assertEquals(1, captured.size());
    assertNull(captured.get(0).status);
    assertTrue(captured.get(0).error.contains("ConnectException"), captured.get(0).error);
  }

  @Test
  public void probeStreamsLikeTheRealChatRequest() throws Exception {
    server.enqueue(new MockResponse().setResponseCode(200)
        .addHeader("Content-Type", "text/event-stream")
        .setBody("data: [DONE]\n\n"));
    LlmConfig config = new LlmConfig();
    config.setApiEndpoint(server.url("/v1").toString());
    config.setModel("gpt-4o");
    config.setApiKey(API_KEY);

    assertTrue(new OpenAiCompatibleProvider().validateConfig(config).isSuccess());
    String body = server.takeRequest().getBody().readUtf8();
    assertTrue(body.contains("\"stream\":true"), body);
    assertTrue(body.contains("\"include_usage\":true"), body);
  }

  @Test
  public void capturesNothingWithDebugModeOff() throws Exception {
    server.enqueue(new MockResponse().setResponseCode(200)
        .addHeader("Content-Type", "text/event-stream")
        .setBody("data: [DONE]\n\n"));
    LlmConfig config = new LlmConfig();
    config.setApiEndpoint(server.url("/v1").toString());
    config.setModel("gpt-4o");
    config.setApiKey(API_KEY);

    try (AiHttpTraceLog.Scope trace = AiHttpTraceLog.open("test")) {
      new OpenAiCompatibleProvider().validateConfig(config);
      assertTrue(trace.exchanges().isEmpty());
    }
  }
}
