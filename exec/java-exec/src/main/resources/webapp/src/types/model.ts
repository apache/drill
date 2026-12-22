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

/** The health states a registration may report; mirrors ModelRegistration.HealthState. */
export type ModelHealthState =
  | 'stable'
  | 'degraded'
  | 'drifting'
  | 'learned-baseline'
  | 'not-monitored'
  | 'schema-changed'
  | 'file-missing'
  | 'owner-lost-access';

/** What runs `predict()` with the model. */
export type ScoringTargetType = 'savedQuery' | 'workflow';

/** One input feature's captured distribution. */
export interface FeatureProfile {
  /** Bucket edges, for a numeric feature. */
  edges?: number[] | null;
  /** Bucket counts, for a numeric feature. */
  counts?: number[] | null;
  /** Value counts, for a categorical feature. */
  categories?: Record<string, number> | null;
}

/**
 * The reference distribution drift is measured against. The server withholds `features`
 * from every read: the profiles are the training data's own distribution, down to each
 * categorical feature's literal values and each numeric feature's range, and a project
 * reader may not be able to select the table they came from. The row count and the
 * capture time are what the detail panel shows.
 */
export interface Baseline {
  features?: Record<string, FeatureProfile> | null;
  rowCount: number;
  capturedAt: number;
}

/** A PMML model registered against a project. Mirrors ModelRegistration field for field. */
export interface ModelRegistration {
  id?: string;
  projectId?: string;
  name: string;
  /** The model file, as `plugin.workspace.`path``. */
  modelPath: string;
  trainingQuery?: string | null;
  scoringTarget?: string | null;
  scoringTargetType?: ScoringTargetType | null;
  registeredBy?: string;
  registeredAt?: number;
  healthState?: ModelHealthState;
  /** The largest of driftByFeature, never a mean. Null before the first check. */
  driftPsi?: number | null;
  /** The latest check's PSI per input feature. Null when nothing was scored. */
  driftByFeature?: Record<string, number> | null;
  lastCheckedAt?: number | null;
  /** Null means "use the shipped default", not zero. */
  thresholdDegraded?: number | null;
  /** Null means "use the shipped default", not zero. */
  thresholdDrifting?: number | null;
  alertedState?: string | null;
  baseline?: Baseline | null;
}

/** One point of the drift series. `state` of 'not-measured' means the check scored nothing. */
export interface DriftPoint {
  at: number;
  psi?: number | null;
  state: string;
  detail?: string | null;
}

export interface DriftSeries {
  modelId: string;
  points: DriftPoint[];
}

/** The body of POST /api/v1/diagnose. */
export interface DiagnosisRequest {
  kind: 'workflow' | 'model';
  id: string;
}

/** An empty diagnosis is an answer, not an error. */
export interface Diagnosis {
  diagnosis: string;
  cached: boolean;
}
