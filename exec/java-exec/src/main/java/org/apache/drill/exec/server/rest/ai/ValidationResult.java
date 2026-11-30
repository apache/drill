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
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Result of validating an LLM configuration.
 */
public class ValidationResult {

  @JsonProperty
  private boolean success;

  @JsonProperty
  private String message;

  // Diagnostic detail for failures (URL hit, HTTP status, response body, exception
  // cause chain). Omitted from JSON when null so successful results stay lean.
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonProperty
  private String details;

  // The HTTP exchanges the test made (token call, probe), secrets masked. Set by the
  // config-test endpoint so the admin can see exactly what was sent and received.
  @JsonInclude(JsonInclude.Include.NON_EMPTY)
  @JsonProperty
  private List<AiHttpExchange> exchanges;

  public ValidationResult() {
  }

  public ValidationResult(boolean success, String message) {
    this(success, message, null);
  }

  public ValidationResult(boolean success, String message, String details) {
    this.success = success;
    this.message = message;
    this.details = details;
  }

  public static ValidationResult ok(String message) {
    return new ValidationResult(true, message);
  }

  public static ValidationResult error(String message) {
    return new ValidationResult(false, message);
  }

  public static ValidationResult error(String message, String details) {
    return new ValidationResult(false, message, details);
  }

  public boolean isSuccess() {
    return success;
  }

  public String getMessage() {
    return message;
  }

  public String getDetails() {
    return details;
  }

  public List<AiHttpExchange> getExchanges() {
    return exchanges;
  }

  public ValidationResult withExchanges(List<AiHttpExchange> exchanges) {
    this.exchanges = exchanges;
    return this;
  }
}
