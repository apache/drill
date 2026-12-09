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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import java.io.FileInputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The "Verify SSL Certificates" switch against a real HTTPS server with a self-signed
 * certificate (the internal-CA case): off must accept it, on must reject it.
 */
public class HttpClientFactorySslTest {

  private static final char[] PASSWORD = "changeit".toCharArray();

  @TempDir
  static Path tempDir;

  private static SSLContext serverContext;

  private MockWebServer server;

  /** Generate a self-signed localhost certificate with the JDK's keytool. */
  @BeforeAll
  public static void createSelfSignedCert() throws Exception {
    Path keystore = tempDir.resolve("server.p12");
    String keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool").toString();
    Process p = new ProcessBuilder(keytool, "-genkeypair", "-alias", "server", "-keyalg", "RSA",
        "-keysize", "2048", "-validity", "2", "-dname", "CN=localhost",
        "-ext", "SAN=dns:localhost,ip:127.0.0.1", "-storetype", "PKCS12",
        "-keystore", keystore.toString(), "-storepass", new String(PASSWORD))
        .redirectErrorStream(true).start();
    assertEquals(0, p.waitFor(), new String(p.getInputStream().readAllBytes()));

    KeyStore ks = KeyStore.getInstance("PKCS12");
    try (FileInputStream in = new FileInputStream(keystore.toFile())) {
      ks.load(in, PASSWORD);
    }
    KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    kmf.init(ks, PASSWORD);
    serverContext = SSLContext.getInstance("TLS");
    serverContext.init(kmf.getKeyManagers(), null, null);
  }

  @BeforeEach
  public void setUp() throws Exception {
    server = new MockWebServer();
    server.useHttps(serverContext.getSocketFactory(), false);
    server.start();
  }

  @AfterEach
  public void tearDown() throws Exception {
    server.shutdown();
  }

  private int get(LlmConfig config) throws Exception {
    server.enqueue(new MockResponse().setResponseCode(200).setBody("ok"));
    OkHttpClient client = HttpClientFactory.createClient(config);
    try (Response response = client.newCall(
        new Request.Builder().url(server.url("/v1/models")).build()).execute()) {
      return response.code();
    }
  }

  @Test
  public void verificationOffAcceptsAnUntrustedCertificate() throws Exception {
    LlmConfig config = new LlmConfig();
    config.setVerifySSL(false);
    assertEquals(200, get(config));
  }

  @Test
  public void verificationOnRejectsAnUntrustedCertificate() {
    LlmConfig config = new LlmConfig();
    config.setVerifySSL(true);
    assertThrows(SSLException.class, () -> get(config));
  }

  @Test
  public void verificationOffStillAppliesWithAConfiguredTruststore() throws Exception {
    // A truststore that does not contain the server's cert: verification-off must win.
    Path emptyTrust = tempDir.resolve("other-trust.p12");
    KeyStore ks = KeyStore.getInstance("PKCS12");
    ks.load(null, null);
    try (java.io.FileOutputStream out = new java.io.FileOutputStream(emptyTrust.toFile())) {
      ks.store(out, PASSWORD);
    }
    LlmConfig config = new LlmConfig();
    config.setTruststorePath(emptyTrust.toString());
    config.setTruststorePassword(new String(PASSWORD));
    config.setTruststoreType("PKCS12");
    config.setVerifySSL(false);
    assertEquals(200, get(config));
  }

  @Test
  public void rejectedCertificateIsExplainedInTheLog() {
    LlmConfig config = new LlmConfig();
    config.setVerifySSL(true);
    try (CapturedLogs trust = new CapturedLogs(DiagnosticTrustManager.class, Level.INFO);
         CapturedLogs calls = new CapturedLogs(AiConnectionEventListener.class, Level.INFO)) {
      assertThrows(SSLException.class, () -> get(config));

      String chain = String.join("\n", trust.at(Level.WARN));
      assertTrue(chain.contains("AI endpoint certificate not trusted"), chain);
      assertTrue(chain.contains("JVM"), chain);
      assertTrue(chain.contains("subject=CN=localhost"), chain);
      assertTrue(chain.contains("sha256="), chain);
      assertTrue(chain.contains("self-signed"), chain);

      String call = String.join("\n", calls.at(Level.WARN));
      assertTrue(call.contains("failed during TLS handshake"), call);
      assertTrue(call.contains("not trusted"), call);
    }
  }

  @Test
  public void trustedCertificateIsLoggedOnlyAtDebug() throws Exception {
    // The server's own keystore as truststore: verification on, and it passes.
    LlmConfig config = new LlmConfig();
    config.setVerifySSL(true);
    config.setTruststorePath(tempDir.resolve("server.p12").toString());
    config.setTruststorePassword(new String(PASSWORD));
    config.setTruststoreType("PKCS12");
    try (CapturedLogs trust = new CapturedLogs(DiagnosticTrustManager.class, Level.DEBUG)) {
      assertEquals(200, get(config));
      assertTrue(trust.at(Level.WARN).isEmpty(), trust.all());
      String debug = String.join("\n", trust.at(Level.DEBUG));
      assertTrue(debug.contains("certificate trusted"), debug);
      assertTrue(debug.contains("server.p12"), debug);
    }
  }
}
