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

import okhttp3.HttpUrl;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Masks secrets in captured AI HTTP traffic so the debug view can show what was sent without
 * exposing credentials.
 *
 * <p>Keys and tokens are shown as a fingerprint, not hidden outright: the first and last four
 * characters, the length and a short SHA-256 prefix (for values of 20+ characters). That is
 * what you need to debug a 401 — "is the key it sent the key I think I configured?" — and it
 * can be checked with {@code printf %s "$KEY" | shasum -a 256 | cut -c1-8}. Passwords and
 * short values are always fully redacted.
 */
public class SecretMasker {

  private static final String[] SENSITIVE_NAME_PARTS = {
      "key", "token", "secret", "auth", "password", "passwd", "cookie", "signature",
      "credential", "session"
  };

  private static final Pattern JSON_SECRET_FIELD = Pattern.compile(
      "(\"(?:access_token|refresh_token|id_token|client_secret|api_key|apiKey|password|secret)\"\\s*:\\s*\")"
          + "([^\"]*)(\")");

  private static final Pattern FORM_SECRET_FIELD = Pattern.compile(
      "((?:^|&)(?:client_secret|password|api_key|refresh_token)=)([^&]*)");

  private static final int FINGERPRINT_MIN_LENGTH = 20;

  /** Values shown as a fingerprint wherever they appear (API key, consumer secret). */
  private final List<String> keys = new ArrayList<>();
  /** Values always fully redacted wherever they appear (passwords). */
  private final List<String> passwords = new ArrayList<>();

  public SecretMasker(LlmConfig config) {
    addIfUseful(keys, config.getApiKey());
    addIfUseful(keys, config.getConsumerSecret());
    addIfUseful(passwords, config.getProxyPassword());
    addIfUseful(passwords, config.getKeystorePassword());
    addIfUseful(passwords, config.getTruststorePassword());
  }

  private static void addIfUseful(List<String> list, String value) {
    // Very short values would match all over the place in a body and mangle it.
    if (value != null && value.trim().length() >= 6) {
      list.add(value.trim());
    }
  }

  /** Fingerprint a key or token: {@code sk-a…wxyz [51 chars, sha256:1a2b3c4d]}. */
  public static String fingerprint(String value) {
    if (value == null) {
      return null;
    }
    int len = value.length();
    if (len < FINGERPRINT_MIN_LENGTH) {
      return redacted(len);
    }
    return value.substring(0, 4) + "…" + value.substring(len - 4)
        + " [" + len + " chars, sha256:" + sha256Prefix(value) + "]";
  }

  private static String redacted(int len) {
    return "[REDACTED " + len + " chars]";
  }

  private static String sha256Prefix(String value) {
    try {
      byte[] digest = MessageDigest.getInstance("SHA-256")
          .digest(value.getBytes(StandardCharsets.UTF_8));
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < 4; i++) {
        sb.append(String.format("%02x", digest[i]));
      }
      return sb.toString();
    } catch (Exception e) {
      return "?";
    }
  }

  static boolean isSensitiveName(String name) {
    String lower = name.toLowerCase(Locale.ROOT);
    for (String part : SENSITIVE_NAME_PARTS) {
      if (lower.contains(part)) {
        return true;
      }
    }
    return false;
  }

  /** Mask one header value according to its name and the known secrets. */
  public String header(String name, String value) {
    if (value == null) {
      return null;
    }
    String lower = name.toLowerCase(Locale.ROOT);
    if (lower.equals("authorization") || lower.equals("proxy-authorization")) {
      return authorization(value);
    }
    if (isSensitiveName(lower)) {
      return passwords.contains(value.trim()) ? redacted(value.length()) : fingerprint(value);
    }
    return scrub(value);
  }

  /**
   * Keep the scheme, mask the credential. Basic credentials are decoded so the username
   * (consumer key) is visible — a wrong username is a common cause of a token-endpoint 401.
   */
  private String authorization(String value) {
    int space = value.indexOf(' ');
    if (space < 0) {
      return fingerprint(value);
    }
    String scheme = value.substring(0, space);
    String credential = value.substring(space + 1).trim();
    if (scheme.equalsIgnoreCase("Basic")) {
      try {
        String decoded = new String(Base64.getDecoder().decode(credential), StandardCharsets.UTF_8);
        int colon = decoded.indexOf(':');
        if (colon >= 0) {
          String password = decoded.substring(colon + 1);
          return "Basic <decoded> " + decoded.substring(0, colon) + ":" + fingerprint(password);
        }
      } catch (IllegalArgumentException e) {
        // Not valid base64; fall through to a plain fingerprint.
      }
    }
    return scheme + " " + fingerprint(credential);
  }

  /** Mask sensitive query parameters and any known secret embedded in the URL. */
  public String url(HttpUrl url) {
    HttpUrl.Builder builder = url.newBuilder();
    boolean changed = false;
    for (String name : url.queryParameterNames()) {
      if (isSensitiveName(name)) {
        String v = url.queryParameter(name);
        builder.setQueryParameter(name, v == null ? null : fingerprint(v));
        changed = true;
      }
    }
    return scrub(changed ? builder.build().toString() : url.toString());
  }

  /** Mask secret-looking JSON / form fields and every known secret in a body. */
  public String body(String body) {
    if (body == null) {
      return null;
    }
    String out = replaceGroup(JSON_SECRET_FIELD.matcher(body), true);
    out = replaceGroup(FORM_SECRET_FIELD.matcher(out), false);
    return scrub(out);
  }

  private static String replaceGroup(Matcher m, boolean hasSuffix) {
    StringBuffer sb = new StringBuffer();
    while (m.find()) {
      String replacement = m.group(1) + fingerprint(m.group(2)) + (hasSuffix ? m.group(3) : "");
      m.appendReplacement(sb, Matcher.quoteReplacement(replacement));
    }
    m.appendTail(sb);
    return sb.toString();
  }

  /** Replace every occurrence of a configured secret, wherever it appears. */
  public String scrub(String text) {
    if (text == null) {
      return null;
    }
    String out = text;
    for (String key : keys) {
      out = out.replace(key, fingerprint(key));
    }
    for (String password : passwords) {
      out = out.replace(password, redacted(password.length()));
    }
    return out;
  }
}
