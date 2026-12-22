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
package org.apache.drill.exec.server.rest;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import org.apache.drill.exec.server.rest.LogLevelManager.LoggerLevel;
import org.apache.drill.test.BaseTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TestLogLevelManager extends BaseTest {

  private static final String CONFIGURED = "test.loglevels.configured";
  private static final String UNCONFIGURED = "test.loglevels.unconfigured";

  private LoggerContext context;

  @Before
  public void setUp() {
    context = (LoggerContext) LoggerFactory.getILoggerFactory();
    // Stands in for a logger that logback.xml gives a level.
    context.getLogger(CONFIGURED).setLevel(Level.WARN);
    context.getLogger(UNCONFIGURED).setLevel(null);
    LogLevelManager.forgetDefaults();
  }

  @After
  public void tearDown() {
    LogLevelManager.resetAll();
    context.getLogger(CONFIGURED).setLevel(null);
    LogLevelManager.forgetDefaults();
  }

  @Test
  public void logbackIsBoundInTests() {
    assertTrue(LogLevelManager.isLogbackBound());
  }

  @Test
  public void listPutsRootFirstAndIncludesConfiguredLoggers() {
    LoggerLevel first = LogLevelManager.list().get(0);
    assertEquals(Logger.ROOT_LOGGER_NAME, first.name);
    assertTrue(first.root);

    LoggerLevel configured = find(CONFIGURED);
    assertEquals("WARN", configured.level);
    assertEquals("WARN", configured.defaultLevel);
    assertFalse(configured.modified);
    assertNull(find(UNCONFIGURED));
  }

  @Test
  public void setAndResetConfiguredLogger() {
    LoggerLevel changed = LogLevelManager.setLevel(CONFIGURED, "debug");
    assertEquals("DEBUG", changed.level);
    assertEquals("WARN", changed.defaultLevel);
    assertTrue(changed.modified);
    assertEquals(Level.DEBUG, context.getLogger(CONFIGURED).getLevel());

    LoggerLevel reset = LogLevelManager.reset(CONFIGURED);
    assertEquals("WARN", reset.level);
    assertFalse(reset.modified);
  }

  @Test
  public void resetUnconfiguredLoggerGoesBackToInheriting() {
    LogLevelManager.setLevel(UNCONFIGURED, "TRACE");
    LoggerLevel listed = find(UNCONFIGURED);
    assertEquals("TRACE", listed.level);
    assertNull(listed.defaultLevel);
    assertTrue(listed.modified);

    LoggerLevel reset = LogLevelManager.reset(UNCONFIGURED);
    assertNull(reset.level);
    assertFalse(reset.modified);
    assertNull(context.getLogger(UNCONFIGURED).getLevel());
    assertNull(find(UNCONFIGURED));
  }

  @Test
  public void resetAllRestoresEveryChange() {
    LogLevelManager.setLevel(CONFIGURED, "ERROR");
    LogLevelManager.setLevel(UNCONFIGURED, "INFO");

    LogLevelManager.resetAll();

    assertEquals(Level.WARN, context.getLogger(CONFIGURED).getLevel());
    assertNull(context.getLogger(UNCONFIGURED).getLevel());
  }

  @Test
  public void rootIsAddressedCaseInsensitively() {
    Level before = context.getLogger(Logger.ROOT_LOGGER_NAME).getLevel();
    try {
      LoggerLevel root = LogLevelManager.setLevel("root", "WARN");
      assertEquals(Logger.ROOT_LOGGER_NAME, root.name);
      assertTrue(root.root);
    } finally {
      context.getLogger(Logger.ROOT_LOGGER_NAME).setLevel(before);
    }
  }

  @Test
  public void rejectsUnknownLevels() {
    // Level.toLevel would silently turn these into DEBUG.
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.setLevel(CONFIGURED, "verbose"));
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.setLevel(CONFIGURED, null));
    assertEquals(Level.WARN, context.getLogger(CONFIGURED).getLevel());
  }

  @Test
  public void rejectsInvalidLoggerNames() {
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.setLevel("", "INFO"));
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.setLevel("a b", "INFO"));
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.setLevel("a..b", "INFO"));
    assertThrows(IllegalArgumentException.class, () -> LogLevelManager.reset("../etc"));
  }

  private static LoggerLevel find(String name) {
    return LogLevelManager.list().stream()
        .filter(l -> l.name.equals(name))
        .findFirst()
        .orElse(null);
  }
}
