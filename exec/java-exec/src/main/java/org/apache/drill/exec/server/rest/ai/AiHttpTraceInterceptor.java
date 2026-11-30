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

import okhttp3.Connection;
import okhttp3.Handshake;
import okhttp3.Headers;
import okhttp3.Interceptor;
import okhttp3.MediaType;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okio.Buffer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Captures each AI HTTP exchange into {@link AiHttpTraceLog} for the Prospector debug view.
 *
 * <p>Installed twice by {@link HttpClientFactory}: as an application interceptor (this class),
 * which records the request Drill built and the response it got, and as a network interceptor
 * ({@link #network()}), which adds what went over the wire for each attempt. The two meet
 * through a request tag. The application interceptor still records a call that failed before
 * reaching the network (DNS, TLS handshake, refused connection), with the exception chain.
 */
public class AiHttpTraceInterceptor implements Interceptor {

  static final int MAX_REQUEST_BODY = 128 * 1024;
  static final int MAX_RESPONSE_BODY = 64 * 1024;

  private final SecretMasker masker;
  private final Map<String, String> clientSettings;

  public AiHttpTraceInterceptor(SecretMasker masker, Map<String, String> clientSettings) {
    this.masker = masker;
    this.clientSettings = clientSettings;
  }

  @Override
  public Response intercept(Chain chain) throws IOException {
    Request request = chain.request();
    AiHttpExchange exchange = new AiHttpExchange();
    exchange.timestamp = System.currentTimeMillis();
    exchange.method = request.method();
    exchange.url = masker.url(request.url());
    exchange.requestHeaders = headers(request.headers());
    exchange.clientSettings.putAll(clientSettings);
    captureRequestBody(request.body(), exchange);

    long start = System.nanoTime();
    try {
      Response response = chain.proceed(
          request.newBuilder().tag(AiHttpExchange.class, exchange).build());
      exchange.status = response.code();
      exchange.statusMessage = response.message();
      exchange.responseHeaders = headers(response.headers());
      captureResponseBody(response, exchange);
      return response;
    } catch (IOException | RuntimeException e) {
      exchange.error = masker.scrub(causeChain(e));
      throw e;
    } finally {
      exchange.durationMs = (System.nanoTime() - start) / 1_000_000;
      AiHttpTraceLog.record(exchange);
    }
  }

  /** The network-level half: records each attempt's wire headers, route and TLS session. */
  public Interceptor network() {
    return chain -> {
      Request request = chain.request();
      AiHttpExchange exchange = request.tag(AiHttpExchange.class);
      if (exchange == null) {
        return chain.proceed(request);
      }
      AiHttpExchange.Hop hop = new AiHttpExchange.Hop();
      hop.url = masker.url(request.url());
      hop.headers = headers(request.headers());
      describeConnection(chain.connection(), hop);
      exchange.hops.add(hop);
      Response response = chain.proceed(request);
      hop.status = response.code();
      return response;
    };
  }

  private void describeConnection(Connection connection, AiHttpExchange.Hop hop) {
    if (connection == null) {
      return;
    }
    hop.proxy = connection.route().proxy().toString();
    hop.remoteAddress = String.valueOf(connection.route().socketAddress());
    hop.protocol = connection.protocol().toString();
    Handshake handshake = connection.handshake();
    if (handshake != null) {
      hop.tlsVersion = handshake.tlsVersion().javaName();
      hop.cipherSuite = handshake.cipherSuite().javaName();
      hop.peerCertificates = new ArrayList<>();
      for (Certificate cert : handshake.peerCertificates()) {
        if (cert instanceof X509Certificate) {
          X509Certificate x509 = (X509Certificate) cert;
          hop.peerCertificates.add("subject=" + x509.getSubjectX500Principal().getName()
              + "; issuer=" + x509.getIssuerX500Principal().getName()
              + "; expires=" + x509.getNotAfter().toInstant());
        }
      }
    }
  }

  private List<AiHttpExchange.Header> headers(Headers headers) {
    List<AiHttpExchange.Header> out = new ArrayList<>();
    for (int i = 0; i < headers.size(); i++) {
      String name = headers.name(i);
      out.add(new AiHttpExchange.Header(name, masker.header(name, headers.value(i))));
    }
    return out;
  }

  private void captureRequestBody(RequestBody body, AiHttpExchange exchange) {
    if (body == null) {
      return;
    }
    try {
      long length = body.contentLength();
      if (length >= 0) {
        exchange.requestBodyBytes = length;
      }
      if (body.isOneShot() || body.isDuplex()) {
        exchange.requestBody = "(one-shot body not captured)";
        return;
      }
      if (!isText(body.contentType())) {
        exchange.requestBody = "(binary body not captured)";
        return;
      }
      Buffer buffer = new Buffer();
      body.writeTo(buffer);
      exchange.requestBodyBytes = buffer.size();
      long take = Math.min(buffer.size(), MAX_REQUEST_BODY);
      exchange.requestBodyTruncated = buffer.size() > MAX_REQUEST_BODY;
      exchange.requestBody = masker.body(buffer.readString(take, StandardCharsets.UTF_8));
    } catch (IOException e) {
      exchange.requestBody = "(could not read body: " + e.getMessage() + ")";
    }
  }

  private void captureResponseBody(Response response, AiHttpExchange exchange) {
    if (response.body() == null) {
      return;
    }
    MediaType type = response.body().contentType();
    String typeName = type == null ? "" : type.toString().toLowerCase(Locale.ROOT);
    // Peeking a successful stream (SSE, NDJSON, or any chunked body of unknown length) would
    // block until MAX_RESPONSE_BODY bytes arrived, stalling the user's chat. Its status and
    // headers are what matter here anyway; error bodies are always captured.
    if (response.isSuccessful() && (typeName.contains("event-stream")
        || typeName.contains("ndjson") || response.body().contentLength() < 0)) {
      exchange.responseBody = "(streaming response; body not captured so the stream is not delayed)";
      return;
    }
    if (type != null && !isText(type)) {
      exchange.responseBody = "(binary body not captured)";
      return;
    }
    try {
      String peeked = response.peekBody(MAX_RESPONSE_BODY + 1L).string();
      exchange.responseBodyTruncated = peeked.length() > MAX_RESPONSE_BODY;
      exchange.responseBody = masker.body(exchange.responseBodyTruncated
          ? peeked.substring(0, MAX_RESPONSE_BODY) : peeked);
    } catch (IOException e) {
      exchange.responseBody = "(could not read body: " + e.getMessage() + ")";
    }
  }

  private static boolean isText(MediaType type) {
    if (type == null) {
      return true;
    }
    String t = type.toString().toLowerCase(Locale.ROOT);
    return t.startsWith("text/") || t.contains("json") || t.contains("xml")
        || t.contains("x-www-form-urlencoded") || t.contains("event-stream");
  }

  static String causeChain(Throwable t) {
    StringBuilder sb = new StringBuilder();
    String prefix = "";
    Throwable cur = t;
    for (int i = 0; cur != null && i < 10; i++, cur = cur.getCause()) {
      sb.append(prefix).append(cur.getClass().getName());
      if (cur.getMessage() != null) {
        sb.append(": ").append(cur.getMessage());
      }
      sb.append('\n');
      prefix = "Caused by: ";
    }
    return sb.toString().trim();
  }
}
