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

import okhttp3.Call;
import okhttp3.Connection;
import okhttp3.EventListener;
import okhttp3.Handshake;
import okhttp3.HttpUrl;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NoRouteToHostException;
import java.net.Proxy;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Logs each step of an outbound AI HTTP call to the Drillbit log, so a connection problem
 * (DNS, proxy, firewall, TLS, gateway) can be pinned to the step that failed.
 *
 * <p>Installed on every AI HTTP client by {@link HttpClientFactory}, whatever the debug-mode
 * setting, so it also covers calls made before anyone thought to turn debugging on.
 * <ul>
 *   <li><b>WARN, always:</b> one line per failed call naming the step that failed, the route
 *       (proxy and resolved address), the time taken, the cause chain and a likely cause.</li>
 *   <li><b>DEBUG:</b> one line per step (proxy selection, DNS, TCP connect, TLS handshake,
 *       request, response headers) and a timing summary when the call ends.</li>
 * </ul>
 * Turn DEBUG on with the logger {@code org.apache.drill.exec.server.rest.ai} in
 * Preferences → Log Levels. Every line for a call carries the same {@code ai-call-N} id.
 * URLs and messages go through {@link SecretMasker}, so keys in query strings are not logged.
 */
public class AiConnectionEventListener extends EventListener {
  private static final Logger logger = LoggerFactory.getLogger(AiConnectionEventListener.class);

  private static final AtomicLong IDS = new AtomicLong();

  /** The step a call is in; named in the failure line. */
  enum Phase {
    STARTING("before connecting"),
    PROXY_SELECT("proxy selection"),
    DNS("DNS lookup"),
    CONNECT("TCP connect"),
    TLS("TLS handshake"),
    SENDING("sending the request"),
    WAITING("waiting for the response headers"),
    READING("reading the response body"),
    DONE("after the response");

    final String label;

    Phase(String label) {
      this.label = label;
    }
  }

  /** One listener per call; OkHttp calls a listener from one thread at a time. */
  public static EventListener.Factory factory(SecretMasker masker) {
    return call -> new AiConnectionEventListener(masker);
  }

  private final SecretMasker masker;
  private final String id;

  private long callStart;
  private long dnsStart;
  private long connectStart;
  private long tlsStart;
  private long requestStart;
  private long dnsMs = -1;
  private long connectMs = -1;
  private long tlsMs = -1;
  private long firstByteMs = -1;

  private volatile Phase phase = Phase.STARTING;
  private String target = "";
  private String proxy = "not chosen yet";
  private String address = "not resolved yet";
  private String tls;
  private String protocol;
  private boolean reusedConnection;
  private int status = -1;

  AiConnectionEventListener(SecretMasker masker) {
    this.masker = masker;
    this.id = "ai-call-" + IDS.incrementAndGet();
  }

  // ---- call lifecycle -----------------------------------------------------

  @Override
  public void callStart(Call call) {
    callStart = System.nanoTime();
    Request request = call.request();
    target = request.method() + " " + masker.url(request.url());
    logger.debug("{} start {}", id, target);
  }

  @Override
  public void callEnd(Call call) {
    phase = Phase.DONE;
    if (logger.isDebugEnabled()) {
      logger.debug("{} done {}: HTTP {} in {} ms ({}){}", id, target, status, elapsed(callStart),
          timings(), route());
    }
  }

  @Override
  public void callFailed(Call call, IOException e) {
    Phase failedIn = phase;
    String cause = masker.scrub(AiHttpTraceInterceptor.causeChain(e)).replace('\n', ' ');
    logger.warn("{} {} failed during {} after {} ms{}: {}. Likely cause: {}",
        id, target, failedIn.label, elapsed(callStart), route(), cause, hint(failedIn, e));
    if (logger.isDebugEnabled()) {
      logger.debug("{} timings before the failure: {}", id, timings(), e);
    }
  }

  @Override
  public void canceled(Call call) {
    logger.debug("{} canceled during {} after {} ms", id, phase.label, elapsed(callStart));
  }

  // ---- proxy and DNS ------------------------------------------------------

  @Override
  public void proxySelectStart(Call call, HttpUrl url) {
    phase = Phase.PROXY_SELECT;
  }

  @Override
  public void proxySelectEnd(Call call, HttpUrl url, List<Proxy> proxies) {
    logger.debug("{} proxy candidates: {}", id, proxies);
  }

  @Override
  public void dnsStart(Call call, String domainName) {
    phase = Phase.DNS;
    dnsStart = System.nanoTime();
    logger.debug("{} DNS lookup of {}", id, domainName);
  }

  @Override
  public void dnsEnd(Call call, String domainName, List<InetAddress> addresses) {
    dnsMs = elapsed(dnsStart);
    logger.debug("{} DNS {} -> {} in {} ms", id, domainName, addresses, dnsMs);
  }

  // ---- connection ---------------------------------------------------------

  @Override
  public void connectStart(Call call, InetSocketAddress socketAddress, Proxy proxy) {
    phase = Phase.CONNECT;
    connectStart = System.nanoTime();
    this.proxy = describe(proxy);
    this.address = String.valueOf(socketAddress);
    logger.debug("{} connecting to {} via {}", id, address, this.proxy);
  }

  @Override
  public void secureConnectStart(Call call) {
    phase = Phase.TLS;
    tlsStart = System.nanoTime();
    logger.debug("{} TLS handshake started", id);
  }

  @Override
  public void secureConnectEnd(Call call, Handshake handshake) {
    tlsMs = elapsed(tlsStart);
    if (handshake != null) {
      tls = handshake.tlsVersion().javaName() + " " + handshake.cipherSuite().javaName();
    }
    logger.debug("{} TLS handshake done in {} ms: {}", id, tlsMs, tls);
  }

  @Override
  public void connectEnd(Call call, InetSocketAddress socketAddress, Proxy proxy, Protocol protocol) {
    connectMs = elapsed(connectStart);
    this.protocol = String.valueOf(protocol);
    logger.debug("{} connected to {} via {} in {} ms ({})", id, socketAddress, describe(proxy),
        connectMs, protocol);
  }

  @Override
  public void connectFailed(Call call, InetSocketAddress socketAddress, Proxy proxy,
      Protocol protocol, IOException e) {
    // OkHttp may try another address or route after this; callFailed reports the final outcome.
    logger.debug("{} connect attempt to {} via {} failed during {} after {} ms: {}", id,
        socketAddress, describe(proxy), phase.label, elapsed(connectStart),
        masker.scrub(String.valueOf(e)));
  }

  @Override
  public void connectionAcquired(Call call, Connection connection) {
    if (connectStart == 0) {
      // No connectStart for this call: OkHttp reused a pooled connection.
      reusedConnection = true;
      proxy = describe(connection.route().proxy());
      address = String.valueOf(connection.route().socketAddress());
      protocol = String.valueOf(connection.protocol());
      Handshake handshake = connection.handshake();
      if (handshake != null) {
        tls = handshake.tlsVersion().javaName() + " " + handshake.cipherSuite().javaName();
      }
      logger.debug("{} reusing connection to {} via {}", id, address, proxy);
    }
  }

  // ---- request and response ----------------------------------------------

  @Override
  public void requestHeadersStart(Call call) {
    phase = Phase.SENDING;
    requestStart = System.nanoTime();
  }

  @Override
  public void requestBodyEnd(Call call, long byteCount) {
    phase = Phase.WAITING;
    logger.debug("{} request body sent ({} bytes)", id, byteCount);
  }

  @Override
  public void requestHeadersEnd(Call call, Request request) {
    // A request without a body is fully sent here.
    if (request.body() == null) {
      phase = Phase.WAITING;
    }
  }

  @Override
  public void requestBodyStart(Call call) {
    phase = Phase.SENDING;
  }

  @Override
  public void requestFailed(Call call, IOException e) {
    logger.debug("{} sending the request failed: {}", id, masker.scrub(String.valueOf(e)));
  }

  @Override
  public void responseHeadersStart(Call call) {
    phase = Phase.WAITING;
  }

  @Override
  public void responseHeadersEnd(Call call, Response response) {
    phase = Phase.READING;
    firstByteMs = elapsed(requestStart);
    status = response.code();
    logger.debug("{} HTTP {} {} after {} ms (content-type {})", id, response.code(),
        response.message(), firstByteMs, response.header("Content-Type"));
  }

  @Override
  public void responseFailed(Call call, IOException e) {
    logger.debug("{} reading the response failed: {}", id, masker.scrub(String.valueOf(e)));
  }

  // ---- helpers ------------------------------------------------------------

  private String route() {
    StringBuilder sb = new StringBuilder(" (proxy ").append(proxy).append(", address ").append(address);
    if (reusedConnection) {
      sb.append(", reused connection");
    }
    if (tls != null) {
      sb.append(", ").append(tls);
    }
    if (protocol != null) {
      sb.append(", ").append(protocol);
    }
    return sb.append(')').toString();
  }

  private String timings() {
    return "dns " + ms(dnsMs) + ", connect " + ms(connectMs) + ", tls " + ms(tlsMs)
        + ", first byte " + ms(firstByteMs);
  }

  private static String ms(long value) {
    return value < 0 ? "-" : value + " ms";
  }

  private static long elapsed(long startNanos) {
    return startNanos == 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
  }

  static String describe(Proxy proxy) {
    if (proxy == null || proxy.type() == Proxy.Type.DIRECT) {
      return "DIRECT";
    }
    return proxy.type() + " " + proxy.address();
  }

  /**
   * A short, likely explanation for a failure, from the step it happened in and the exception.
   * Worded as a pointer, not a verdict: the cause chain in the same line is the evidence.
   */
  static String hint(Phase phase, IOException e) {
    String all = AiHttpTraceInterceptor.causeChain(e).toLowerCase(Locale.ROOT);
    if (has(e, UnknownHostException.class)) {
      return "the Drillbit host cannot resolve this name. Check DNS on the Drillbit, or whether "
          + "the endpoint is only reachable through a proxy (set Proxy URL in Prospector settings; "
          + "JVM and environment proxy settings are not used).";
    }
    if (all.contains("failed to authenticate with proxy")) {
      return "the proxy rejected the credentials. Check the proxy username and password.";
    }
    if (all.contains("unexpected response code for connect")) {
      return "the proxy refused to open a tunnel to the endpoint. Check that the proxy allows "
          + "this host and port.";
    }
    if (has(e, SSLHandshakeException.class) || phase == Phase.TLS) {
      if (all.contains("pkix") || all.contains("certification path")
          || all.contains("unable to find valid")) {
        return "the server's certificate is not trusted by the configured truststore. The "
            + "'AI endpoint certificate not trusted' warning just before this line lists the chain "
            + "the server presented; if the issuer is your organization's proxy or TLS-inspection "
            + "CA, add that CA to the truststore.";
      }
      if (all.contains("no subject alternative") || all.contains("hostname")) {
        return "the certificate does not match the host name in the endpoint URL.";
      }
      if (all.contains("protocol_version") || all.contains("no appropriate protocol")
          || all.contains("handshake_failure")) {
        return "Drill and the server could not agree on a TLS version or cipher.";
      }
      if (all.contains("bad_certificate") || all.contains("certificate_required")) {
        return "the server rejected or required a client certificate (mTLS). Check the client "
            + "certificate settings.";
      }
      return "the TLS handshake failed. A proxy or firewall that intercepts TLS is a common cause.";
    }
    if (has(e, ConnectException.class) || has(e, NoRouteToHostException.class)) {
      return "nothing accepted the connection at that address. Check firewall rules, the port, "
          + "and whether a proxy is required.";
    }
    if (has(e, SocketTimeoutException.class) || e instanceof InterruptedIOException) {
      switch (phase) {
        case CONNECT:
          return "the connection attempt timed out: usually a firewall silently dropping traffic, "
              + "or a proxy that is required but not configured.";
        case WAITING:
          return "the endpoint accepted the request but did not answer within the read timeout. "
              + "Raise the read timeout, or check the gateway.";
        case READING:
          return "the response stream stalled for longer than the read timeout.";
        default:
          return "a timeout during " + phase.label + ".";
      }
    }
    if (has(e, SocketException.class) && (all.contains("reset") || all.contains("broken pipe"))) {
      return "the connection was reset by the other side, often a proxy or firewall closing it.";
    }
    if (has(e, SSLException.class)) {
      return "a TLS error after the handshake, often a proxy or firewall interfering.";
    }
    return "see the cause chain.";
  }

  private static boolean has(Throwable t, Class<? extends Throwable> type) {
    Throwable cur = t;
    for (int i = 0; cur != null && i < 10; i++, cur = cur.getCause()) {
      if (type.isInstance(cur)) {
        return true;
      }
    }
    return false;
  }
}
