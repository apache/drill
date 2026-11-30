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

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One captured HTTP exchange between Drill and an AI provider, as shown in the Prospector
 * debug view. Secrets are masked before they are stored here (see {@link SecretMasker}).
 *
 * <p>{@code requestHeaders} are the headers Drill set; each {@link Hop} records what actually
 * went over the wire for one network attempt (including headers OkHttp adds, the proxy, the
 * resolved address and TLS details). More than one hop means a redirect or retry happened.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class AiHttpExchange {

  /** A header name/value pair. A list rather than a map, so repeated headers survive. */
  public static class Header {
    public String name;
    public String value;

    public Header() {
    }

    public Header(String name, String value) {
      this.name = name;
      this.value = value;
    }
  }

  /** One network-level attempt: what went over the wire and how the connection was made. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public static class Hop {
    public String url;
    public List<Header> headers = new ArrayList<>();
    public String proxy;
    public String remoteAddress;
    public String protocol;
    public String tlsVersion;
    public String cipherSuite;
    public List<String> peerCertificates;
    public Integer status;
  }

  public long id;
  public long timestamp;
  /** Which feature made the call: test, chat, workflow, or other. */
  public String label;
  public long durationMs;

  public String method;
  public String url;
  public List<Header> requestHeaders = new ArrayList<>();
  public String requestBody;
  public Long requestBodyBytes;
  public boolean requestBodyTruncated;

  public List<Hop> hops = new ArrayList<>();

  public Integer status;
  public String statusMessage;
  public List<Header> responseHeaders;
  public String responseBody;
  public boolean responseBodyTruncated;

  /** Exception cause chain when the call never got a response (DNS, TLS, refused, timeout). */
  public String error;

  /** The effective client settings: proxy, truststore, client cert, SSL verification, timeouts. */
  public Map<String, String> clientSettings = new LinkedHashMap<>();
}
