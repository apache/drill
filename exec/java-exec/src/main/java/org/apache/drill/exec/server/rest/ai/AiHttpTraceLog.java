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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory log of the most recent AI HTTP exchanges captured while Prospector debug mode is
 * on (and always for Test Connection). Never persisted: it lives on this Drillbit only and is
 * lost on restart. Bodies can contain prompts and query data, so it is exposed to admins only.
 *
 * <p>Callers label their calls with {@link #open(String)}; the scope also collects the
 * exchanges made on the current thread, which is how Test Connection returns its own trace.
 * This relies on provider calls being synchronous ({@code Call.execute()}), which they all are.
 */
public final class AiHttpTraceLog {
  private static final Logger logger = LoggerFactory.getLogger(AiHttpTraceLog.class);

  static final int MAX_ENTRIES = 25;

  private static final Deque<AiHttpExchange> RECENT = new ArrayDeque<>();
  private static final AtomicLong NEXT_ID = new AtomicLong(1);
  private static final ThreadLocal<Scope> CURRENT = new ThreadLocal<>();

  private AiHttpTraceLog() {
  }

  /** Label the AI calls made on this thread until the scope is closed, and collect them. */
  public static Scope open(String label) {
    Scope scope = new Scope(label, CURRENT.get());
    CURRENT.set(scope);
    return scope;
  }

  static void record(AiHttpExchange exchange) {
    Scope scope = CURRENT.get();
    exchange.id = NEXT_ID.getAndIncrement();
    exchange.label = scope != null ? scope.label : "other";
    synchronized (RECENT) {
      RECENT.addFirst(exchange);
      while (RECENT.size() > MAX_ENTRIES) {
        RECENT.removeLast();
      }
    }
    if (scope != null) {
      scope.exchanges.add(exchange);
    }
    logger.info("AI HTTP [{}] {} {} -> {} in {} ms (Prospector debug trace #{})",
        exchange.label, exchange.method, exchange.url,
        exchange.status != null ? exchange.status : "no response: " + firstLine(exchange.error),
        exchange.durationMs, exchange.id);
  }

  private static String firstLine(String s) {
    if (s == null) {
      return "unknown error";
    }
    int nl = s.indexOf('\n');
    return nl < 0 ? s : s.substring(0, nl);
  }

  /** The captured exchanges, newest first. */
  public static List<AiHttpExchange> recent() {
    synchronized (RECENT) {
      return new ArrayList<>(RECENT);
    }
  }

  public static void clear() {
    synchronized (RECENT) {
      RECENT.clear();
    }
  }

  /** A labelled capture scope for the current thread. Close it in a finally/try-with-resources. */
  public static final class Scope implements AutoCloseable {
    private final String label;
    private final Scope previous;
    private final List<AiHttpExchange> exchanges = new ArrayList<>();

    private Scope(String label, Scope previous) {
      this.label = label;
      this.previous = previous;
    }

    /** Exchanges recorded on this thread since the scope was opened, oldest first. */
    public List<AiHttpExchange> exchanges() {
      return exchanges;
    }

    @Override
    public void close() {
      if (previous != null) {
        CURRENT.set(previous);
      } else {
        CURRENT.remove();
      }
    }
  }
}
