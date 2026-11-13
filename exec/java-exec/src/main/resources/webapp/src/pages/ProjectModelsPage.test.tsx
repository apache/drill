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
import ProjectModelsPage, {
  canWriteProject, downloadFileName, downloadRefusal, isDiagnosable, parseModelPath,
} from './ProjectModelsPage';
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

/** Monitored as a user who is no longer in the project. */
const orphaned: ModelRegistration = {
  ...churn, id: 'm5', name: 'Orphan', healthState: 'owner-lost-access', registeredBy: 'alice',
};

/** One threshold overridden, the other left on its shipped default. */
const halfTuned: ModelRegistration = {
  ...churn, id: 'm4', name: 'Tenure', healthState: 'degraded', driftPsi: 0.21,
  thresholdDegraded: 0.2, thresholdDrifting: null,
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

const listModels = vi.fn(async (): Promise<ModelRegistration[]> => []);
const getDriftSeries = vi.fn(async () => series);
const updateModel = vi.fn(async (_id: string, m: ModelRegistration) => m);
const deleteModel = vi.fn(async () => undefined);
const rebaselineModel = vi.fn(async () => churn);
const checkModel = vi.fn(async () => churn);
const diagnose = vi.fn(async () => ({ diagnosis: '', cached: false }));
const registerModel = vi.fn(async (m: ModelRegistration) => ({ ...m, id: 'm9' }));

vi.mock('../api/models', () => ({
  listModels: (...a: unknown[]) => listModels(...(a as [])),
  getDriftSeries: (...a: unknown[]) => getDriftSeries(...(a as [])),
  updateModel: (...a: unknown[]) => updateModel(...(a as [string, ModelRegistration])),
  deleteModel: (...a: unknown[]) => deleteModel(...(a as [])),
  rebaselineModel: (...a: unknown[]) => rebaselineModel(...(a as [])),
  checkModel: (...a: unknown[]) => checkModel(...(a as [])),
  registerModel: (...a: unknown[]) => registerModel(...(a as [ModelRegistration])),
  getModel: vi.fn(),
  diagnose: (...a: unknown[]) => diagnose(...(a as [])),
  DEFAULT_THRESHOLD_DEGRADED: 0.1,
  DEFAULT_THRESHOLD_DRIFTING: 0.25,
}));

let currentUser = { username: 'me', isAdmin: false, authEnabled: true };

// The upload target the project's files endpoint serves from. Only a model file inside it
// can be downloaded; everything else must say so rather than 400 on a raw anchor.
vi.mock('../api/uploads', () => ({
  getUploadStatus: vi.fn(async () => ({
    configured: true, plugin: 'dfs', workspace: 'uploads', maxSizeBytes: 1024,
  })),
  downloadProjectFileUrl: (projectId: string, name: string) =>
    `/api/v1/projects/${encodeURIComponent(projectId)}/files/${encodeURIComponent(name)}/content`,
}));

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

function renderPage(entry = '/projects/p1/models') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter
        initialEntries={[entry]}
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
    listModels.mockResolvedValue([churn, fresh, gone, halfTuned, orphaned]);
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
    expect(panel).not.toHaveTextContent(/\bmean\b|average PSI/i);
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
    expect(screen.getByRole('link', { name: /download/i }))
      .toHaveAttribute('href', '/api/v1/projects/p1/files/churn.pmml/content');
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

  it('calls a threshold a shipped default or an override per value', async () => {
    renderPage();
    await select('Tenure');
    const panel = await screen.findByTestId('model-detail');
    expect(panel).toHaveTextContent('degraded 0.2 (overridden), drifting 0.25 (shipped default)');
    // A marked model the diagnosis endpoint cannot explain says so instead of staying silent.
    expect(screen.queryByRole('button', { name: /^diagnose$/i })).toBeNull();
    expect(panel).toHaveTextContent(/no diagnosis to fetch for drift itself/i);
  });

  it('refuses to submit an empty re-baseline query or model path', async () => {
    renderPage();
    await select('Churn');
    fireEvent.click(await screen.findByRole('button', { name: /re-baseline/i }));
    const query = await screen.findByLabelText(/baseline query/i);
    fireEvent.change(query, { target: { value: '   ' } });
    // An empty query means "use the stored training query" to the server, so emptying the
    // box must not submit and silently re-run the old one.
    expect(await screen.findByRole('button', { name: /^re-baseline now$/i })).toBeDisabled();
    expect(rebaselineModel).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole('button', { name: /^cancel$/i }));

    fireEvent.click(await screen.findByRole('button', { name: /replace model file/i }));
    const path = await screen.findByLabelText(/new model file path/i);
    fireEvent.change(path, { target: { value: '' } });
    expect(await screen.findByRole('button', { name: /^replace$/i })).toBeDisabled();
    expect(updateModel).not.toHaveBeenCalled();
  });

  it('selects a model from the keyboard', async () => {
    renderPage();
    const row = await screen.findByRole('button', { name: /Churn, Stable/ });
    expect(row).toHaveAttribute('tabIndex', '0');
    expect(row).toHaveAttribute('aria-pressed', 'false');
    fireEvent.keyDown(row, { key: 'Enter' });
    expect(await screen.findByTestId('model-detail')).toHaveTextContent('Churn');
    expect(screen.getByRole('button', { name: /Churn, Stable/ })).toHaveAttribute('aria-pressed', 'true');
    // Space selects too, as a button does.
    fireEvent.keyDown(await screen.findByRole('button', { name: /Fraud, Learned baseline/ }), { key: ' ' });
    await waitFor(() => expect(screen.getByTestId('model-detail')).toHaveTextContent('Fraud'));
  });

  it('selects the model the health badge linked to', async () => {
    renderPage('/projects/p1/models?model=m4');
    expect(await screen.findByTestId('model-detail')).toHaveTextContent('Tenure');
    // The parameter seeds the selection once; it must not reimpose itself afterwards.
    await select('Churn');
    await waitFor(() => expect(screen.getByTestId('model-detail')).toHaveTextContent('Churn'));
  });

  it('falls back to nothing selected when ?model= names a model the project does not have', async () => {
    renderPage('/projects/p1/models?model=nope');
    expect(await screen.findByText('Churn')).toBeInTheDocument();
    expect(screen.queryByTestId('model-detail')).toBeNull();
  });

  it('explains a model whose monitoring user left the project and how to take it over', async () => {
    renderPage();
    await select('Orphan');
    const panel = await screen.findByTestId('model-detail');
    expect(screen.getAllByText('Owner lost access').length).toBeGreaterThan(0);
    expect(panel).toHaveTextContent(/alice is no longer a member of this project/i);
    expect(panel).toHaveTextContent(/re-baseline/i);

    // The cheap recovery has to be named, and named first. Re-baseline retires the
    // baseline and, with no training query, asks for SQL the reader may not have, while
    // "Check drift now" re-tests membership and puts a re-added user back in service
    // with the history intact.
    const banner = screen.getByText('Monitoring is stopped').closest('.ant-alert') as HTMLElement;
    const copy = banner.textContent ?? '';
    expect(copy).toMatch(/check drift now/i);
    expect(copy.search(/check drift now/i)).toBeLessThan(copy.search(/re-baseline/i));
  });

  it('submits the scoring target type the select shows when nobody touches it', async () => {
    renderPage();
    fireEvent.click(await screen.findByRole('button', { name: /register model/i }));
    fireEvent.change(await screen.findByLabelText(/model name/i), { target: { value: 'New' } });
    fireEvent.change(screen.getByLabelText(/model file path/i),
      { target: { value: 'dfs.`uploads`.`p1/new.pmml`' } });
    fireEvent.change(screen.getByLabelText(/^scoring target$/i), { target: { value: 'wf-42' } });
    fireEvent.click(screen.getByRole('button', { name: /^register$/i }));

    // The select reads "Workflow", so an untouched dialog must not send undefined, which
    // the server reads as a saved-query id: the model would register, report Stable and
    // then fail every check for good.
    await waitFor(() => expect(registerModel).toHaveBeenCalled());
    expect(registerModel.mock.calls[0][0]).toMatchObject({
      name: 'New', scoringTarget: 'wf-42', scoringTargetType: 'workflow', projectId: 'p1',
    });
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
    await waitFor(() => expect(updateModel).toHaveBeenCalledWith('m3', {
      ...gone, modelPath: 'dfs.`uploads`.`p1/uplift-v2.pmml`',
    }));
    // A missing file cannot be served, so Download is inert rather than a dead link.
    expect(screen.queryByRole('link', { name: /download/i })).toBeNull();
    expect(screen.getByRole('button', { name: /download/i })).toBeDisabled();
  });
});

describe('parseModelPath', () => {
  it('splits a backticked path', () => {
    expect(parseModelPath('dfs.`uploads`.`p1/churn.pmml`'))
      .toEqual({ plugin: 'dfs', workspace: 'uploads', path: 'p1/churn.pmml' });
  });
  it('splits an unquoted path', () => {
    expect(parseModelPath('dfs.models.churn.pmml'))
      .toEqual({ plugin: 'dfs', workspace: 'models', path: 'churn.pmml' });
  });
  it('rejects a string that is not a three-part path', () => {
    expect(parseModelPath('churn.pmml')).toBeNull();
    expect(parseModelPath('')).toBeNull();
  });
});

describe('downloadFileName', () => {
  const upload = { configured: true, plugin: 'dfs', workspace: 'uploads' };
  const at = (modelPath: string, extra: Partial<ModelRegistration> = {}) =>
    ({ ...churn, modelPath, ...extra });

  it('names the file for a model inside the project upload folder', () => {
    expect(downloadFileName(at('dfs.`uploads`.`p1/churn.pmml`'), 'p1', upload)).toBe('churn.pmml');
  });
  it('refuses a file in another workspace, which the endpoint would resolve wrongly', () => {
    expect(downloadFileName(at('dfs.`models`.`churn.pmml`'), 'p1', upload)).toBeNull();
  });
  it('refuses a file under another plugin', () => {
    expect(downloadFileName(at('s3.`uploads`.`p1/churn.pmml`'), 'p1', upload)).toBeNull();
  });
  it('refuses a nested name, which the endpoint rejects with a 400', () => {
    expect(downloadFileName(at('dfs.`uploads`.`p1/sub/churn.pmml`'), 'p1', upload)).toBeNull();
  });
  it('refuses another project\u2019s folder', () => {
    expect(downloadFileName(at('dfs.`uploads`.`p2/churn.pmml`'), 'p1', upload)).toBeNull();
  });
  it('refuses a missing file', () => {
    expect(downloadFileName(at('dfs.`uploads`.`p1/churn.pmml`', { healthState: 'file-missing' }),
      'p1', upload)).toBeNull();
  });
  it('serves a plugin name that differs from the target only in case', () => {
    // Drill lowercases a storage plugin name, so DFS and dfs are the same plugin.
    expect(downloadFileName(at('DFS.`uploads`.`p1/churn.pmml`'), 'p1', upload)).toBe('churn.pmml');
  });
  it('refuses a workspace that differs from the target only in case', () => {
    // A workspace is an exact key in the plugin configuration for both resolvers, so
    // `Uploads` is not `uploads` and may not even exist. Offering a working Download
    // beside a health state of file-missing is the symptom of claiming otherwise.
    expect(downloadFileName(at('dfs.`Uploads`.`p1/churn.pmml`'), 'p1', upload)).toBeNull();
  });
  it('refuses when no upload target is configured', () => {
    expect(downloadFileName(at('dfs.`uploads`.`p1/churn.pmml`'), 'p1', { configured: false })).toBeNull();
    expect(downloadFileName(at('dfs.`uploads`.`p1/churn.pmml`'), 'p1', undefined)).toBeNull();
  });
});

describe('isDiagnosable', () => {
  const measured = [{ at: 1, psi: 0.4, state: 'drifting' }];

  it('diagnoses a schema change and a missing file', () => {
    expect(isDiagnosable({ ...churn, healthState: 'schema-changed' }, measured)).toBe(true);
    expect(isDiagnosable({ ...churn, healthState: 'file-missing' }, [])).toBe(true);
  });
  it('does not offer a diagnosis for drift past a threshold, which the endpoint cannot explain', () => {
    expect(isDiagnosable({ ...churn, healthState: 'drifting' }, measured)).toBe(false);
    expect(isDiagnosable({ ...churn, healthState: 'degraded' }, measured)).toBe(false);
    expect(isDiagnosable({ ...churn, healthState: 'learned-baseline' }, measured)).toBe(false);
  });
  it('diagnoses a badge-less model whose last check measured nothing', () => {
    expect(isDiagnosable({ ...churn, healthState: 'stable' },
      [...measured, { at: 2, psi: null, state: 'not-measured', detail: 'the scoring query returned no rows' }]))
      .toBe(true);
  });
  it('ignores an earlier not-measured point once a later check measured something', () => {
    expect(isDiagnosable({ ...churn, healthState: 'stable' },
      [{ at: 1, psi: null, state: 'not-measured' }, { at: 2, psi: 0.01, state: 'stable' }])).toBe(false);
  });
  it('offers nothing for a model that has never been checked', () => {
    expect(isDiagnosable({ ...churn, healthState: 'stable' }, [])).toBe(false);
  });
});

describe('canWriteProject', () => {
  const owner = { username: 'me', isAdmin: false, authEnabled: true };
  const editor = { username: 'pal', isAdmin: false, authEnabled: true };
  const viewer = { username: 'nosy', isAdmin: false, authEnabled: true };
  const admin = { username: 'root', isAdmin: true, authEnabled: true };
  const anon = { username: 'anonymous', isAdmin: false, authEnabled: false };
  const shared = { ...project, sharedWith: ['pal'] } as Project;

  it('lets the owner write', () => {
    expect(canWriteProject(owner, project)).toBe(true);
  });
  it('lets a sharedWith editor write', () => {
    expect(canWriteProject(editor, shared)).toBe(true);
    expect(canWriteProject(editor, project)).toBe(false);
  });
  it('refuses a viewer', () => {
    expect(canWriteProject(viewer, project)).toBe(false);
  });
  it('lets an admin write', () => {
    expect(canWriteProject(admin, project)).toBe(true);
  });
  it('lets anyone write when auth is off', () => {
    expect(canWriteProject(anon, project)).toBe(true);
  });
  it('refuses when the user or the project is still loading', () => {
    expect(canWriteProject(undefined, project)).toBe(false);
    expect(canWriteProject(owner, undefined)).toBe(false);
  });
});

describe('downloadRefusal', () => {
  it('says the file is gone for a missing file', () => {
    expect(downloadRefusal({ ...churn, healthState: 'file-missing' }, { configured: true }))
      .toMatch(/no longer resolves/i);
  });
  it('does not claim the file is outside the folder while the target is unknown', () => {
    // In flight, failed, or nothing configured: all three land here, and a model that is in
    // the upload folder must not be told it is somewhere else.
    for (const upload of [undefined, { configured: false }]) {
      const text = downloadRefusal(churn, upload);
      expect(text).toMatch(/could not read this cluster\u2019s upload target/i);
      expect(text).not.toMatch(/is not in it/i);
    }
  });
  it('names the path when the target is known and the file is elsewhere', () => {
    expect(downloadRefusal({ ...churn, modelPath: 'dfs.`models`.`x.pmml`' }, { configured: true }))
      .toMatch(/dfs\.`models`\.`x\.pmml` is not in it/);
  });
});
