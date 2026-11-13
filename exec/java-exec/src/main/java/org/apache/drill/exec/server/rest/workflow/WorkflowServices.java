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
package org.apache.drill.exec.server.rest.workflow;

import java.util.List;

/** Side-effecting capabilities the runner lends to actions; faked in tests. */
public interface WorkflowServices {
  /** Runs the statements in order on one Drill session as the given user. */
  void executeStatements(List<String> sql, String userName, int timeoutSeconds) throws Exception;

  void sendMail(List<String> to, String subject, String body) throws Exception;

  /**
   * Asks the configured model to complete the prompt and returns its text, truncated to maxChars.
   * Never returns null; throws when no provider is configured or the call fails.
   *
   * @param user the identity the call is recorded against in AI analytics, normally the
   *     workflow's owner, since nobody is at a keyboard when a scheduled run spends tokens
   */
  String summarize(String prompt, int maxChars, String user) throws Exception;

  /**
   * As {@link #summarize(String, int, String)}, but records the call in AI analytics
   * under the given feature slug so each caller's tokens and cost are attributed to it
   * rather than lumped under the scheduled summary. Defaults to the 3-arg form, which
   * keeps a services implementation that does not distinguish features working.
   *
   * <p>This default delegates <em>down</em> to the abstract 3-arg form, so an
   * implementation must not satisfy that one by calling this default: the two would
   * recurse until the stack ran out. An implementation that wants per-feature
   * attribution overrides both, as {@code WorkflowRunner} does.
   *
   * @param feature the slug the usage event is filed under in /ai-analytics
   */
  default String summarize(String prompt, int maxChars, String user, String feature)
      throws Exception {
    return summarize(prompt, maxChars, user);
  }

  /**
   * Whether the administrator allows query data (columns and row values) to be sent to the model.
   * The services layer cannot inspect a prompt string, so any action that calls
   * {@link #summarize} must consult this flag itself; the gate protects ai_summary only.
   * Defaults to false so a services implementation that does not know withholds data.
   */
  default boolean sendDataToAi() {
    return false;
  }
}
