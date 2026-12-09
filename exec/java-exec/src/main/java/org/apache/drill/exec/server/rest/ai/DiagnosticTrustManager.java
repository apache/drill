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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.X509ExtendedTrustManager;
import javax.net.ssl.X509TrustManager;
import java.net.Socket;
import java.security.MessageDigest;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Date;

/**
 * Wraps the trust manager of an AI HTTP client so a rejected server certificate is explained
 * in the Drillbit log.
 *
 * <p>"PKIX path building failed" says only that the chain was not trusted. Behind a corporate
 * proxy the usual reason is that the proxy re-signs TLS with its own CA, which the JVM does
 * not know. This logs, at WARN, the chain the server actually presented (subject, issuer,
 * validity, SHA-256 fingerprint) and which truststore it was checked against, so that can be
 * seen without packet captures. At DEBUG it also logs the chain of every accepted handshake.
 *
 * <p>It changes no decision: every check is delegated, and the delegate's exception rethrown.
 * It extends {@link X509ExtendedTrustManager} so the JDK does not wrap it and add or drop
 * checks; the socket and engine variants go to the delegate's when it has them.
 */
class DiagnosticTrustManager extends X509ExtendedTrustManager {
  private static final Logger logger = LoggerFactory.getLogger(DiagnosticTrustManager.class);

  private final X509TrustManager delegate;
  private final String trustSource;

  /**
   * @param delegate the trust manager that makes the decisions
   * @param trustSource what the delegate trusts, for the log, e.g. "JVM default truststore"
   */
  DiagnosticTrustManager(X509TrustManager delegate, String trustSource) {
    this.delegate = delegate;
    this.trustSource = trustSource;
  }

  String trustSource() {
    return trustSource;
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    try {
      delegate.checkServerTrusted(chain, authType);
    } catch (CertificateException e) {
      logRejected(chain, e);
      throw e;
    }
    logAccepted(chain);
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
      throws CertificateException {
    try {
      if (delegate instanceof X509ExtendedTrustManager) {
        ((X509ExtendedTrustManager) delegate).checkServerTrusted(chain, authType, socket);
      } else {
        delegate.checkServerTrusted(chain, authType);
      }
    } catch (CertificateException e) {
      logRejected(chain, e);
      throw e;
    }
    logAccepted(chain);
  }

  @Override
  public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
      throws CertificateException {
    try {
      if (delegate instanceof X509ExtendedTrustManager) {
        ((X509ExtendedTrustManager) delegate).checkServerTrusted(chain, authType, engine);
      } else {
        delegate.checkServerTrusted(chain, authType);
      }
    } catch (CertificateException e) {
      logRejected(chain, e);
      throw e;
    }
    logAccepted(chain);
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
    delegate.checkClientTrusted(chain, authType);
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
      throws CertificateException {
    if (delegate instanceof X509ExtendedTrustManager) {
      ((X509ExtendedTrustManager) delegate).checkClientTrusted(chain, authType, socket);
    } else {
      delegate.checkClientTrusted(chain, authType);
    }
  }

  @Override
  public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
      throws CertificateException {
    if (delegate instanceof X509ExtendedTrustManager) {
      ((X509ExtendedTrustManager) delegate).checkClientTrusted(chain, authType, engine);
    } else {
      delegate.checkClientTrusted(chain, authType);
    }
  }

  @Override
  public X509Certificate[] getAcceptedIssuers() {
    return delegate.getAcceptedIssuers();
  }

  private void logRejected(X509Certificate[] chain, CertificateException e) {
    logger.warn("AI endpoint certificate not trusted: {}. Checked against: {}. The server "
        + "presented:\n{}{}", rootMessage(e), trustSource, describeChain(chain), chainHint(chain));
  }

  private void logAccepted(X509Certificate[] chain) {
    if (logger.isDebugEnabled()) {
      logger.debug("AI endpoint certificate trusted (checked against {}):\n{}", trustSource,
          describeChain(chain));
    }
  }

  /** One line per certificate, server first, flagging any outside its validity period. */
  static String describeChain(X509Certificate[] chain) {
    if (chain == null || chain.length == 0) {
      return "  (no certificates)";
    }
    Date now = new Date();
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < chain.length; i++) {
      X509Certificate cert = chain[i];
      sb.append("  [").append(i).append("] subject=").append(cert.getSubjectX500Principal().getName())
          .append("; issuer=").append(cert.getIssuerX500Principal().getName())
          .append("; valid ").append(cert.getNotBefore().toInstant())
          .append(" to ").append(cert.getNotAfter().toInstant());
      if (now.after(cert.getNotAfter())) {
        sb.append(" (EXPIRED)");
      } else if (now.before(cert.getNotBefore())) {
        sb.append(" (NOT YET VALID)");
      }
      sb.append("; sha256=").append(sha256(cert));
      if (i < chain.length - 1) {
        sb.append('\n');
      }
    }
    return sb.toString();
  }

  /** What the shape of the chain suggests, beyond the exception message. */
  static String chainHint(X509Certificate[] chain) {
    if (chain == null || chain.length == 0) {
      return "";
    }
    X509Certificate last = chain[chain.length - 1];
    boolean selfSigned = last.getSubjectX500Principal().equals(last.getIssuerX500Principal());
    if (chain.length == 1 && selfSigned) {
      return "\nThe server certificate is self-signed: add it, or the CA that issued it, to the "
          + "truststore.";
    }
    if (!selfSigned) {
      return "\nThe chain ends at an intermediate, not a root: add the CA named in the last "
          + "issuer= above to the truststore. If that issuer is your organization's proxy or "
          + "TLS-inspection CA, the traffic is being intercepted and that CA is the one to add.";
    }
    return "\nAdd the root CA (the last certificate above) to the truststore. If it is your "
        + "organization's proxy or TLS-inspection CA, the traffic is being intercepted.";
  }

  private static String rootMessage(Throwable t) {
    Throwable cur = t;
    for (int i = 0; cur.getCause() != null && i < 10; i++) {
      cur = cur.getCause();
    }
    return cur.getClass().getSimpleName() + ": " + cur.getMessage();
  }

  private static String sha256(X509Certificate cert) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256").digest(cert.getEncoded());
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < digest.length; i++) {
        if (i > 0) {
          sb.append(':');
        }
        sb.append(String.format("%02X", digest[i]));
      }
      return sb.toString();
    } catch (Exception e) {
      return "?";
    }
  }
}
