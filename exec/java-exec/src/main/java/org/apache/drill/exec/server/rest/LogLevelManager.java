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
import com.fasterxml.jackson.annotation.JsonProperty;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Reads and changes Logback logger levels on this Drillbit while it runs.
 *
 * <p>Changes are not persisted and apply to this node only: a restart, or Logback
 * reloading its configuration, puts every logger back to {@code logback.xml}.
 *
 * <p>The levels each logger had before the first change are captured on first use
 * and treated as the defaults that {@link #reset} restores. That snapshot is taken
 * before this class changes anything, so it reflects the configuration file.
 *
 * <p>This class links against Logback. Callers must check {@link #isLogbackBound()}
 * (which does not touch any Logback type) before calling anything else, so that a
 * Drill embedded with another SLF4J binding fails cleanly instead of with a
 * {@code NoClassDefFoundError}.
 */
public final class LogLevelManager {
  private static final org.slf4j.Logger logger = LoggerFactory.getLogger(LogLevelManager.class);

  private static final String LOGBACK_CONTEXT_CLASS = "ch.qos.logback.classic.LoggerContext";

  /** Levels offered in the UI, most verbose first. */
  public static final List<String> LEVELS =
      Collections.unmodifiableList(Arrays.asList("TRACE", "DEBUG", "INFO", "WARN", "ERROR", "OFF"));

  /** Java-style logger names: dotted identifiers, plus {@code $} for nested classes. */
  private static final Pattern LOGGER_NAME = Pattern.compile("[A-Za-z0-9_$\\-]+(\\.[A-Za-z0-9_$\\-]+)*");

  private static final Object LOCK = new Object();

  /** Logger name to its configured level; a null value means it had no explicit level. */
  private static Map<String, Level> defaults;

  private LogLevelManager() { }

  /**
   * True when SLF4J is bound to Logback, the only backend this class can drive.
   */
  public static boolean isLogbackBound() {
    return LOGBACK_CONTEXT_CLASS.equals(LoggerFactory.getILoggerFactory().getClass().getName());
  }

  /**
   * Lists the root logger and every logger with an explicit level, whether set by
   * {@code logback.xml} or at runtime, with the root first and the rest by name.
   */
  public static List<LoggerLevel> list() {
    synchronized (LOCK) {
      Map<String, Level> configured = defaults();
      List<LoggerLevel> result = new ArrayList<>();
      for (Logger log : context().getLoggerList()) {
        String name = log.getName();
        boolean isRoot = Logger.ROOT_LOGGER_NAME.equals(name);
        if (log.getLevel() == null && !configured.containsKey(name) && !isRoot) {
          continue;
        }
        result.add(describe(log, configured));
      }
      result.sort((a, b) -> {
        if (a.root != b.root) {
          return a.root ? -1 : 1;
        }
        return a.name.compareTo(b.name);
      });
      return result;
    }
  }

  /**
   * Sets a logger's level, creating the logger if it does not exist yet.
   *
   * @param name a logger name, or {@code ROOT}
   * @param level one of {@link #LEVELS}, case ignored
   * @return the logger's state after the change
   * @throws IllegalArgumentException if the name or level is not valid
   */
  public static LoggerLevel setLevel(String name, String level) {
    String loggerName = validateName(name);
    Level newLevel = parseLevel(level);
    synchronized (LOCK) {
      Map<String, Level> configured = defaults();
      Logger log = context().getLogger(loggerName);
      Level before = log.getEffectiveLevel();
      log.setLevel(newLevel);
      logger.info("Log level of '{}' changed from {} to {} through the web UI", log.getName(), before, newLevel);
      return describe(log, configured);
    }
  }

  /**
   * Puts a logger back to the level it had in {@code logback.xml}. A logger that had
   * no level there goes back to inheriting from its parent.
   *
   * @throws IllegalArgumentException if the name is not valid
   */
  public static LoggerLevel reset(String name) {
    String loggerName = validateName(name);
    synchronized (LOCK) {
      Map<String, Level> configured = defaults();
      Logger log = context().getLogger(loggerName);
      Level original = configured.get(log.getName());
      if (original == null && Logger.ROOT_LOGGER_NAME.equals(log.getName())) {
        original = Level.DEBUG; // Logback's own root default; unreachable with a config file
      }
      log.setLevel(original);
      logger.info("Log level of '{}' reset to {} through the web UI", log.getName(),
          original == null ? "inherited (" + log.getEffectiveLevel() + ")" : original);
      return describe(log, configured);
    }
  }

  /**
   * Puts every logger changed at runtime back to its {@code logback.xml} level.
   */
  public static void resetAll() {
    synchronized (LOCK) {
      Map<String, Level> configured = defaults();
      for (Logger log : context().getLoggerList()) {
        Level original = configured.get(log.getName());
        if (log.getLevel() != original && !(original == null && Logger.ROOT_LOGGER_NAME.equals(log.getName()))) {
          log.setLevel(original);
        }
      }
      logger.info("All log levels reset to their configured values through the web UI");
    }
  }

  /** Forgets the captured defaults. For tests only. */
  static void forgetDefaults() {
    synchronized (LOCK) {
      defaults = null;
    }
  }

  private static LoggerContext context() {
    return (LoggerContext) LoggerFactory.getILoggerFactory();
  }

  private static Map<String, Level> defaults() {
    if (defaults == null) {
      Map<String, Level> snapshot = new HashMap<>();
      for (Logger log : context().getLoggerList()) {
        if (log.getLevel() != null) {
          snapshot.put(log.getName(), log.getLevel());
        }
      }
      defaults = snapshot;
    }
    return defaults;
  }

  private static LoggerLevel describe(Logger log, Map<String, Level> configured) {
    Level original = configured.get(log.getName());
    Level level = log.getLevel();
    boolean isRoot = Logger.ROOT_LOGGER_NAME.equals(log.getName());
    boolean modified = isRoot ? original != null && level != original : level != original;
    return new LoggerLevel(
        log.getName(),
        level == null ? null : level.toString(),
        log.getEffectiveLevel().toString(),
        original == null ? null : original.toString(),
        modified,
        isRoot);
  }

  private static String validateName(String name) {
    if (name == null || name.trim().isEmpty()) {
      throw new IllegalArgumentException("Logger name is required");
    }
    String trimmed = name.trim();
    if (Logger.ROOT_LOGGER_NAME.equalsIgnoreCase(trimmed)) {
      return Logger.ROOT_LOGGER_NAME;
    }
    if (trimmed.length() > 256 || !LOGGER_NAME.matcher(trimmed).matches()) {
      throw new IllegalArgumentException("Invalid logger name: " + trimmed);
    }
    return trimmed;
  }

  private static Level parseLevel(String level) {
    // Level.toLevel falls back to DEBUG on unknown input, so check the name first.
    if (level == null || !LEVELS.contains(level.trim().toUpperCase())) {
      throw new IllegalArgumentException("Invalid log level: " + level + ". Expected one of " + LEVELS);
    }
    return Level.toLevel(level.trim().toUpperCase());
  }

  /**
   * One logger's state, as the REST API returns it.
   */
  public static class LoggerLevel {
    /** Logger name; {@code ROOT} for the root logger. */
    @JsonProperty public final String name;
    /** Level set on this logger, or null when it inherits from its parent. */
    @JsonProperty public final String level;
    /** Level actually in force, after inheritance. */
    @JsonProperty public final String effectiveLevel;
    /** Level from {@code logback.xml}, or null when the file set none. */
    @JsonProperty public final String defaultLevel;
    /** True when the level differs from {@link #defaultLevel}. */
    @JsonProperty public final boolean modified;
    @JsonProperty public final boolean root;

    public LoggerLevel(String name, String level, String effectiveLevel,
                       String defaultLevel, boolean modified, boolean root) {
      this.name = name;
      this.level = level;
      this.effectiveLevel = effectiveLevel;
      this.defaultLevel = defaultLevel;
      this.modified = modified;
      this.root = root;
    }
  }
}
