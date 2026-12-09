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

import okhttp3.Interceptor;
import okhttp3.Request;
import okhttp3.Response;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Logs each AI request line and its headers at DEBUG, masked with {@link SecretMasker}.
 *
 * <p>Masking is by header name (anything containing key, token, secret, auth, password,
 * cookie and so on) and by value (the configured API key, consumer secret and passwords,
 * wherever they appear), so a custom gateway header such as {@code x-gateway-key} is masked
 * too, not only a fixed list of well-known names. Keys are shown as fingerprints (first and
 * last four characters, length, SHA-256 prefix), which is enough to tell whether the
 * configured key is the one being sent.
 */
public class SensitiveHeaderRedactor implements Interceptor {
  private static final Logger logger = LoggerFactory.getLogger(SensitiveHeaderRedactor.class);

  private final SecretMasker masker;

  /** Masks by header name only; no configured secrets are known. */
  public SensitiveHeaderRedactor() {
    this(new SecretMasker(new LlmConfig()));
  }

  public SensitiveHeaderRedactor(SecretMasker masker) {
    this.masker = masker;
  }

  /** Whether this interceptor would log anything; checked when a client is built. */
  public static boolean isEnabled() {
    return logger.isDebugEnabled();
  }

  @Override
  public Response intercept(Chain chain) throws IOException {
    Request request = chain.request();
    if (logger.isDebugEnabled()) {
      logger.debug(describe(request));
    }
    return chain.proceed(request);
  }

  /** The request line and headers, masked. */
  String describe(Request request) {
    StringBuilder logMsg = new StringBuilder("HTTP Request: ")
        .append(request.method()).append(' ').append(masker.url(request.url()));
    for (int i = 0; i < request.headers().size(); i++) {
      String name = request.headers().name(i);
      logMsg.append("\n  ").append(name).append(": ")
          .append(masker.header(name, request.headers().value(i)));
    }
    return logMsg.toString();
  }
}
