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
import { describe, it, expect } from 'vitest';
import { featureLabel } from './aiFeatures';

describe('FEATURE_LABEL', () => {
  it('falls back to the raw slug for unknown features', () => {
    expect(featureLabel('sql_lab_chat')).toBe('SQL Lab chat');
    expect(featureLabel('something_new')).toBe('something_new');
  });

  it('labels every server-emitted slug, so each is selectable in the filter', () => {
    // The dashboard builds its feature filter from Object.entries(FEATURE_LABEL), so a
    // server slug missing here shows raw in the table and cannot be filtered on.
    for (const slug of [
      'config_test',
      'transpile',
      'workflow_ai_summary',
      'failure_diagnosis',
      'prospector_chat',
    ]) {
      expect(featureLabel(slug)).not.toBe(slug);
    }
    expect(featureLabel('failure_diagnosis')).toBe('Failure diagnosis');
  });
});
