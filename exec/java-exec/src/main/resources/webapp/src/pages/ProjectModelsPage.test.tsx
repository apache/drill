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
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import ProjectModelsPage from './ProjectModelsPage';
import type { DriftSeries, ModelRegistration } from '../types/model';
import type { Project } from '../types';

const churn: ModelRegistration = {
  id: 'm1',
  projectId: 'p1',
  name: 'Churn',
  modelPath: 'dfs.`uploads`.`p1/churn.pmml`',
  trainingQuery: 'SELECT tenure, charges FROM dfs.`train.csv`',
  scoringTarget: 'wf-7',
  scoringTargetType: 'workflow',
  registeredBy: 'me',
  registeredAt: 1_700_000_000_000,
  healthState: 'stable',
  driftPsi: 0.042,
  driftByFeature: { tenure: 0.042, charges: 0.011 },
  lastCheckedAt: 1_700_086_400_000,
  baseline: { rowCount: 1200, capturedAt: 1_700_000_000_000, features: {} },
};

const fresh: ModelRegistration = {
  id: 'm2',
  projectId: 'p1',
  name: 'Fraud',
  modelPath: 'dfs.`uploads`.`p1/fraud.pmml`',
  scoringTarget: 'sq-3',
  scoringTargetType: 'savedQuery',
  registeredBy: 'me',
  registeredAt: 1_700_000_000_000,
  healthState: 'learned-baseline',
};

const gone: ModelRegistration = {
  id: 'm3',
  projectId: 'p1',
  name: 'Uplift',
  modelPath: 'dfs.`uploads`.`p1/uplift.pmml`',
  trainingQuery: 'SELECT a, b FROM dfs.`uplift.csv`',
  scoringTarget: 'wf-9',
  scoringTargetType: 'workflow',
  registeredBy: 'me',
  registeredAt: 1_700_000_000_000,
  healthState: 'file-missing',
};

const series: DriftSeries = {
  modelId: 'm1',
  points: [
    { at: 1_700_000_000_000, psi: 0.02, state: 'stable' },
    { at: 1_700_086_400_000, psi: 0.042, state: 'stable' },
  ],
};

const project = {
  id: 'p1', name: 'Alpha', tags: [], owner: 'me', isPublic: false,
  sharedWith: [], viewers: ['nosy'],
  datasets: [], savedQueryIds: [], visualizationIds: [], dashboardIds: [], wikiPages: [],
  createdAt: 1, updatedAt: 1,
} as Project;

const listModels = vi.fn(async () => [churn, fresh, gone]);
const getDriftSeries = vi.fn(async () => series);
const updateModel = vi.fn(async (_id: string, m: ModelRegistration) => m);
const deleteModel = vi.fn(async () => undefined);
const rebaselineModel = vi.fn(async () => churn);
const checkModel = vi.fn(async () => churn);
const diagnose = vi.fn(async () => ({ diagnosis: '', cached: false }));

vi.mock('../api/models', () => ({
  listModels: (...a: unknown[]) => listModels(...(a as [])),
  getDriftSeries: (...a: unknown[]) => getDriftSeries(...(a as [])),
  updateModel: (...a: unknown[]) => updateModel(...(a as [string, ModelRegistration])),
  deleteModel: (...a: unknown[]) => deleteModel(...(a as [])),
  rebaselineModel: (...a: unknown[]) => rebaselineModel(...(a as [])),
  checkModel: (...a: unknown[]) => checkModel(...(a as [])),
  registerModel: vi.fn(),
  getModel: vi.fn(),
  diagnose: (...a: unknown[]) => diagnose(...(a as [])),
  DEFAULT_THRESHOLD_DEGRADED: 0.1,
  DEFAULT_THRESHOLD_DRIFTING: 0.25,
}));

let currentUser = { username: 'me', isAdmin: false, authEnabled: true };

vi.mock('../hooks/useCurrentUser', () => ({
  useCurrentUser: () => ({
    user: currentUser,
    isLoading: false,
    canEdit: () => true,
    canView: () => true,
    isProjectOwner: () => true,
  }),
}));

vi.mock('../contexts/ProjectContext', () => ({
  useProjectContext: () => ({
    project, projectId: 'p1', isLoading: false, error: null,
    savedQueryIdSet: new Set(), visualizationIdSet: new Set(), dashboardIdSet: new Set(),
  }),
}));

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter
        initialEntries={['/projects/p1/models']}
        future={{ v7_startTransition: true, v7_relativeSplatPath: true }}
      >
        <ProjectModelsPage />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

/** Click a model in the left-hand list. */
async function select(name: string) {
  fireEvent.click(await screen.findByText(name));
}

describe('ProjectModelsPage', () => {
  beforeEach(() => {
    currentUser = { username: 'me', isAdmin: false, authEnabled: true };
    vi.clearAllMocks();
    listModels.mockResolvedValue([churn, fresh, gone]);
    getDriftSeries.mockResolvedValue(series);
    updateModel.mockImplementation(async (_id, m) => m);
    deleteModel.mockResolvedValue(undefined);
    rebaselineModel.mockResolvedValue(churn);
  });

  it('renders each model with its health pill', async () => {
    renderPage();
    expect(await screen.findByText('Churn')).toBeInTheDocument();
    expect(screen.getByText('Fraud')).toBeInTheDocument();
    expect(screen.getByText('Uplift')).toBeInTheDocument();
    expect(screen.getByText('Stable')).toBeInTheDocument();
    expect(screen.getByText('Learned baseline')).toBeInTheDocument();
    expect(screen.getByText('File missing')).toBeInTheDocument();
  });

  it('shows per-feature PSI in the detail panel for the selected model', async () => {
    renderPage();
    await select('Churn');
    const panel = await screen.findByTestId('model-detail');
    expect(panel).toHaveTextContent('tenure');
    expect(panel).toHaveTextContent('0.042');
    expect(panel).toHaveTextContent('charges');
    expect(panel).toHaveTextContent('0.011');
    // The aggregate is the worst feature, not an average, and must say so.
    expect(panel).toHaveTextContent('Drift PSI (worst feature)');
    expect(panel).not.toHaveTextContent(/mean|average PSI/i);
  });

  it('shows "Learned baseline" wording for a model with no training query', async () => {
    renderPage();
    await select('Fraud');
    const panel = await screen.findByTestId('model-detail');
    expect(panel).toHaveTextContent(/baseline was learned from live scoring data/i);
    expect(panel).toHaveTextContent(/weaker reference than training data/i);
  });

  it('disables Retrain with a tooltip explaining no fitting script is attached', async () => {
    renderPage();
    await select('Churn');
    const retrain = await screen.findByRole('button', { name: /retrain/i });
    expect(retrain).toBeDisabled();
    fireEvent.mouseEnter(retrain.parentElement as HTMLElement);
    expect(await screen.findByText(/no fitting script is attached/i)).toBeInTheDocument();
  });

  it('hides the editing actions for a viewer and still offers Download', async () => {
    currentUser = { username: 'nosy', isAdmin: false, authEnabled: true };
    renderPage();
    await select('Churn');
    await screen.findByTestId('model-detail');
    expect(screen.getByRole('link', { name: /download/i })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /re-baseline/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /^delete$/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /retrain/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /replace model file/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /register model/i })).toBeNull();
    expect(screen.queryByRole('button', { name: /override thresholds/i })).toBeNull();
  });

  it('asks whether to delete the file when deleting a registration', async () => {
    renderPage();
    await select('Churn');
    fireEvent.click(await screen.findByRole('button', { name: /^delete$/i }));
    const box = await screen.findByRole('checkbox', { name: /also delete the model file/i });
    expect(box).not.toBeChecked();
    fireEvent.click(box);
    fireEvent.click(await screen.findByRole('button', { name: /unregister/i }));
    await waitFor(() => expect(deleteModel).toHaveBeenCalledWith('m1', true));
  });

  it('opens the re-baseline dialog prefilled with the stored training query, editable', async () => {
    renderPage();
    await select('Churn');
    fireEvent.click(await screen.findByRole('button', { name: /re-baseline/i }));
    const box = await screen.findByLabelText(/baseline query/i);
    expect(box).toHaveValue('SELECT tenure, charges FROM dfs.`train.csv`');
    fireEvent.change(box, { target: { value: 'SELECT tenure FROM dfs.`train2.csv`' } });
    fireEvent.click(await screen.findByRole('button', { name: /^re-baseline now$/i }));
    await waitFor(() => expect(rebaselineModel)
      .toHaveBeenCalledWith('m1', 'SELECT tenure FROM dfs.`train2.csv`'));
  });

  it('renders a "File missing" state offering Replace model file', async () => {
    renderPage();
    await select('Uplift');
    const panel = await screen.findByTestId('model-detail');
    expect(panel).toHaveTextContent(/model file no longer resolves/i);
    fireEvent.click(await screen.findByRole('button', { name: /replace model file/i }));
    const input = await screen.findByLabelText(/new model file path/i);
    fireEvent.change(input, { target: { value: 'dfs.`uploads`.`p1/uplift-v2.pmml`' } });
    fireEvent.click(await screen.findByRole('button', { name: /^replace$/i }));
    // The PUT is a full replace, so every editable field must travel with it or the
    // server clears the training query, the scoring target and the thresholds.
    await waitFor(() => expect(updateModel).toHaveBeenCalledWith('m3', expect.objectContaining({
      name: 'Uplift',
      modelPath: 'dfs.`uploads`.`p1/uplift-v2.pmml`',
      trainingQuery: 'SELECT a, b FROM dfs.`uplift.csv`',
      scoringTarget: 'wf-9',
      scoringTargetType: 'workflow',
    })));
  });
});
