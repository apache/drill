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
import apiClient from './client';
import type { Diagnosis, DriftSeries, ModelRegistration } from '../types/model';

const BASE = '/api/v1/models';

/** PSI above which a model reports `degraded`, when the registration overrides nothing. */
export const DEFAULT_THRESHOLD_DEGRADED = 0.1;
/** PSI above which a model reports `drifting`, when the registration overrides nothing. */
export const DEFAULT_THRESHOLD_DRIFTING = 0.25;

export async function listModels(projectId?: string): Promise<ModelRegistration[]> {
  return (await apiClient.get(BASE, { params: projectId ? { projectId } : {} })).data;
}
export async function getModel(id: string): Promise<ModelRegistration> {
  return (await apiClient.get(`${BASE}/${id}`)).data;
}
export async function registerModel(m: ModelRegistration): Promise<ModelRegistration> {
  return (await apiClient.post(BASE, m)).data;
}
/**
 * A full replace, not a patch: every editable field is taken verbatim, so the caller must
 * send the whole registration or the server clears what was left out.
 */
export async function updateModel(id: string, m: ModelRegistration): Promise<ModelRegistration> {
  return (await apiClient.put(`${BASE}/${id}`, m)).data;
}
/** `deleteFile` defaults to false server-side; deleting the file is a separate choice. */
export async function deleteModel(id: string, deleteFile = false): Promise<void> {
  await apiClient.delete(`${BASE}/${id}`, { params: { deleteFile } });
}
/** Runs as the caller. An omitted query means the stored training query. */
export async function rebaselineModel(id: string, query?: string): Promise<ModelRegistration> {
  return (await apiClient.post(`${BASE}/${id}/rebaseline`, query ? { query } : {})).data;
}
export async function checkModel(id: string): Promise<ModelRegistration> {
  return (await apiClient.post(`${BASE}/${id}/check`)).data;
}
/** Empty rather than 404 before the first check. */
export async function getDriftSeries(id: string): Promise<DriftSeries> {
  return (await apiClient.get(`${BASE}/${id}/drift`)).data;
}
/** 200 with an empty diagnosis when Prospector is unconfigured or nothing needs explaining. */
export async function diagnose(kind: 'workflow' | 'model', id: string): Promise<Diagnosis> {
  return (await apiClient.post('/api/v1/diagnose', { kind, id })).data;
}
