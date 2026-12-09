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
import axios from 'axios';
import apiClient from './client';

export interface LogFile {
  name: string;
  size: string;
  lastModified: string;
}

export interface LogContent {
  name: string;
  lines: string[];
  maxLines: number;
}

export async function getLogFiles(): Promise<LogFile[]> {
  const { data } = await axios.get<LogFile[]>('/logs.json');
  return data;
}

export async function getLogContent(name: string): Promise<LogContent> {
  const { data } = await axios.get<LogContent>(`/log/${encodeURIComponent(name)}/content.json`);
  return data;
}

export function getLogDownloadUrl(name: string): string {
  return `/log/${encodeURIComponent(name)}/download`;
}

export interface LogSqlStatus {
  logDirConfigured: boolean;
  logDir: string | null;
  workspaceExists: boolean;
  formatExists: boolean;
  ready: boolean;
}

export interface LogSetupResponse {
  success: boolean;
  message: string;
}

export async function getLogSqlStatus(): Promise<LogSqlStatus> {
  const { data } = await axios.get<LogSqlStatus>('/api/v1/logs/sql-status');
  return data;
}

export async function setupLogSql(): Promise<LogSetupResponse> {
  const { data } = await axios.post<LogSetupResponse>('/api/v1/logs/sql-setup');
  return data;
}

// ---------------------------------------------------------------------------
// Runtime log levels (admin only). Changes apply to the Drillbit serving the
// request and last until it restarts.
// ---------------------------------------------------------------------------

export interface LoggerLevel {
  /** Logger name; 'ROOT' for the root logger. */
  name: string;
  /** Level set on this logger, or null when it inherits from its parent. */
  level: string | null;
  /** Level in force after inheritance. */
  effectiveLevel: string;
  /** Level from logback.xml, or null when the file set none. */
  defaultLevel: string | null;
  /** True when the level differs from defaultLevel. */
  modified: boolean;
  root: boolean;
}

export interface LogLevelsResponse {
  levels: string[];
  loggers: LoggerLevel[];
}

const LOG_LEVELS_BASE = '/api/v1/logs/levels';

export async function getLogLevels(): Promise<LogLevelsResponse> {
  const { data } = await apiClient.get<LogLevelsResponse>(LOG_LEVELS_BASE);
  return data;
}

export async function setLogLevel(logger: string, level: string): Promise<LoggerLevel> {
  const { data } = await apiClient.put<LoggerLevel>(LOG_LEVELS_BASE, { logger, level });
  return data;
}

export async function resetLogLevel(logger: string): Promise<LoggerLevel> {
  const { data } = await apiClient.delete<LoggerLevel>(`${LOG_LEVELS_BASE}/${encodeURIComponent(logger)}`);
  return data;
}

export async function resetAllLogLevels(): Promise<LogLevelsResponse> {
  const { data } = await apiClient.delete<LogLevelsResponse>(LOG_LEVELS_BASE);
  return data;
}
