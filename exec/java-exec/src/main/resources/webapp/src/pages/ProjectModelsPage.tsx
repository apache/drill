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
import { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert, Button, Card, Checkbox, Descriptions, Empty, Input, InputNumber, List, Modal,
  Select, Space, Spin, Table, Tag, Tooltip, Typography, message,
} from 'antd';
import { ExperimentOutlined, PlusOutlined } from '@ant-design/icons';
import dayjs from 'dayjs';
import { useProjectContext } from '../contexts/ProjectContext';
import { useCurrentUser } from '../hooks/useCurrentUser';
import { getErrorMessage } from '../api/client';
import { downloadProjectFileUrl, getUploadStatus } from '../api/uploads';
import {
  DEFAULT_THRESHOLD_DEGRADED, DEFAULT_THRESHOLD_DRIFTING, checkModel, deleteModel, diagnose,
  getDriftSeries, listModels, rebaselineModel, registerModel, updateModel,
} from '../api/models';
import type { DriftPoint, ModelHealthState, ModelRegistration, ScoringTargetType } from '../types/model';
import type { Project } from '../types';

const { Text, Paragraph, Title } = Typography;

/** Health pill wording and colour. Keep the labels in step with ModelRegistration.HealthState. */
const HEALTH: Record<ModelHealthState, { label: string; color: string }> = {
  stable: { label: 'Stable', color: 'green' },
  degraded: { label: 'Degraded', color: 'orange' },
  drifting: { label: 'Drifting', color: 'red' },
  'learned-baseline': { label: 'Learned baseline', color: 'blue' },
  'not-monitored': { label: 'Not monitored', color: 'default' },
  'schema-changed': { label: 'Schema changed', color: 'volcano' },
  'file-missing': { label: 'File missing', color: 'red' },
  'owner-lost-access': { label: 'Owner lost access', color: 'volcano' },
};

/** What the register dialog's select shows, and so what an untouched dialog submits. */
const DEFAULT_SCORING_TARGET_TYPE: ScoringTargetType = 'workflow';

const RETRAIN_DISABLED = 'Retrain is unavailable because no fitting script is attached to this '
  + 'model. Models imported or fitted in a notebook carry no script; attaching one comes with a '
  + 'later release.';

/**
 * Whether this user may change the project's models. Mirrors the project role model: the owner
 * and `sharedWith` members are editors, `viewers` are not, and an admin (or auth being off)
 * edits everything.
 */
export function canWriteProject(
  user: { username: string; isAdmin: boolean; authEnabled: boolean } | undefined,
  project: Project | undefined
): boolean {
  if (!user || !project) {
    return false;
  }
  if (!user.authEnabled || user.isAdmin) {
    return true;
  }
  return user.username === project.owner || (project.sharedWith || []).includes(user.username);
}

/** The three parts of a model path, `plugin.workspace.`path``, with the backticks dropped. */
export interface ParsedModelPath {
  plugin: string;
  workspace: string;
  path: string;
}

/** Splits `plugin.workspace.`path``. Null when the string is not of that shape. */
export function parseModelPath(modelPath: string): ParsedModelPath | null {
  const m = (modelPath || '').trim().match(/^`?([^`.]+)`?\.`?([^`.]+)`?\.`?(.+?)`?$/);
  return m ? { plugin: m[1], workspace: m[2], path: m[3] } : null;
}

/**
 * The file name to download, or null when this model's file cannot be served.
 *
 * The only file endpoint Drill exposes to the UI is the project upload one,
 * `/api/v1/projects/{id}/files/{name}/content`, and it resolves the name inside the
 * configured upload target alone: it ignores the plugin and workspace in the model path and
 * refuses any name containing a slash. A model file may live anywhere a workspace reaches,
 * so most paths are not downloadable and must say so rather than serving a 400 page, or,
 * worse, a same-named file out of the upload folder. A missing file is never downloadable.
 */
export function downloadFileName(
  model: ModelRegistration,
  projectId: string | undefined,
  upload: { configured: boolean; plugin?: string | null; workspace?: string | null } | undefined
): string | null {
  if (!projectId || model.healthState === 'file-missing' || !upload?.configured) {
    return null;
  }
  const parsed = parseModelPath(model.modelPath);
  // Drill lowercases a storage plugin name, so a path registered as `DFS` against a `dfs`
  // target is the same plugin. A workspace is not: both resolvers that reach a model file,
  // `ModelResources.resolve` and `MLUtils.getFullFilePath`, look it up with an exact
  // `workspaces.containsKey`, so `Uploads` against an `uploads` target is a workspace that
  // probably does not exist. Treating it as a match offered a working Download beside a
  // health state of file-missing.
  const samePlugin = parsed
    && parsed.plugin.toLowerCase() === (upload.plugin || '').toLowerCase();
  if (!parsed || !samePlugin || parsed.workspace !== (upload.workspace || '')) {
    return null;
  }
  const prefix = `${projectId}/`;
  if (!parsed.path.startsWith(prefix)) {
    return null;
  }
  const name = parsed.path.slice(prefix.length);
  return name && !name.includes('/') ? name : null;
}

/**
 * Whether the diagnosis endpoint has anything to say about this model. It explains
 * schema-changed, file-missing and checks that could not be measured; for a model that is
 * simply past its threshold it answers 200 with an empty diagnosis, so offering the button
 * there would look broken. A stable model whose latest check measured nothing is diagnosable
 * even though it carries no badge, because the unmeasurable check is the thing to explain.
 */
export function isDiagnosable(model: ModelRegistration, points: DriftPoint[]): boolean {
  if (model.healthState === 'schema-changed' || model.healthState === 'file-missing') {
    return true;
  }
  const last = points.length ? points[points.length - 1] : undefined;
  return last?.state === 'not-measured';
}

/**
 * Why a model's file cannot be downloaded. The unknown-target branch matters: until
 * `getUploadStatus` answers, and if it fails or reports nothing configured, a file that is in
 * the upload folder must not be told it is somewhere else.
 */
export function downloadRefusal(
  model: ModelRegistration,
  upload: { configured: boolean } | undefined
): string {
  if (model.healthState === 'file-missing') {
    return 'The model file no longer resolves, so there is nothing to download.';
  }
  if (!upload?.configured) {
    return 'Drill could not read this cluster\u2019s upload target, so it cannot serve the file. '
      + 'Fetch it from its own workspace instead.';
  }
  return `Drill can only serve a file from this project\u2019s upload folder, and ${model.modelPath} `
    + 'is not in it. Fetch it from its own workspace instead.';
}

function when(ts?: number | null): string {
  return ts ? dayjs(ts).format('YYYY-MM-DD HH:mm') : 'never';
}

function psi(value?: number | null): string {
  return value === null || value === undefined ? '—' : value.toFixed(3);
}

/** A small inline bar chart of the drift series; a not-measured point renders as a gap. */
function DriftChart({ points }: { points: DriftPoint[] }) {
  if (!points.length) {
    return <Text type="secondary">No drift checks yet.</Text>;
  }
  const peak = Math.max(0.3, ...points.map((p) => p.psi ?? 0));
  return (
    <div style={{ display: 'flex', alignItems: 'flex-end', gap: 3, height: 72 }} data-testid="drift-chart">
      {points.map((p) => (
        <Tooltip
          key={`${p.at}-${p.state}`}
          title={`${when(p.at)} · ${p.state}${p.psi == null ? '' : ` · PSI ${psi(p.psi)}`}${p.detail ? ` · ${p.detail}` : ''}`}
        >
          <div
            style={{
              width: 10,
              height: p.psi == null ? 3 : Math.max(3, Math.round((p.psi / peak) * 68)),
              background: p.psi == null ? 'var(--color-border-secondary)'
                : p.psi >= DEFAULT_THRESHOLD_DRIFTING ? 'var(--color-error, #ff4d4f)'
                  : p.psi >= DEFAULT_THRESHOLD_DEGRADED ? 'var(--color-warning, #faad14)'
                    : 'var(--color-success, #52c41a)',
              borderRadius: 2,
            }}
          />
        </Tooltip>
      ))}
    </div>
  );
}

export default function ProjectModelsPage() {
  const { project, projectId } = useProjectContext();
  const { user } = useCurrentUser();
  const queryClient = useQueryClient();
  const canWrite = canWriteProject(user, project);

  const [selectedId, setSelectedId] = useState<string | undefined>();
  const [deleteOpen, setDeleteOpen] = useState(false);
  const [deleteFile, setDeleteFile] = useState(false);
  const [rebaselineOpen, setRebaselineOpen] = useState(false);
  const [rebaselineQuery, setRebaselineQuery] = useState('');
  const [replaceOpen, setReplaceOpen] = useState(false);
  const [replacePath, setReplacePath] = useState('');
  const [registerOpen, setRegisterOpen] = useState(false);
  // The scoring target type is seeded with what the dialog's select shows, so an
  // untouched select submits the type it displays. Sending undefined registers happily
  // and then reads a workflow id as a saved-query id, which resolves to nothing: the
  // model reports Stable and fails every check from then on.
  const [draft, setDraft] = useState<ModelRegistration>(
    { name: '', modelPath: '', scoringTargetType: DEFAULT_SCORING_TARGET_TYPE });
  const [thresholdsOpen, setThresholdsOpen] = useState(false);
  const [degraded, setDegraded] = useState<number | null>(null);
  const [drifting, setDrifting] = useState<number | null>(null);
  const [diagnosis, setDiagnosis] = useState<string | undefined>();

  // The project health badge links here as ?model={id}, so a click-through lands on the
  // model that raised it. It seeds the selection rather than driving it: the parameter is
  // applied once per value, so the user's next click is not overridden, and an id this
  // project does not have leaves the default selection alone.
  const [searchParams] = useSearchParams();
  const linkedId = searchParams.get('model');
  const seededFrom = useRef<string | null>(null);

  const { data: upload } = useQuery({ queryKey: ['uploadStatus'], queryFn: getUploadStatus });

  const { data: models = [], isLoading } = useQuery({
    queryKey: ['models', projectId],
    queryFn: () => listModels(projectId),
    enabled: !!projectId,
  });

  const selected = useMemo(
    () => models.find((m) => m.id === selectedId),
    [models, selectedId]
  );

  const { data: series } = useQuery({
    queryKey: ['model-drift', selectedId],
    queryFn: () => getDriftSeries(selectedId as string),
    enabled: !!selectedId,
  });
  const points = series?.points ?? [];

  useEffect(() => {
    setDiagnosis(undefined);
  }, [selectedId]);

  useEffect(() => {
    if (!linkedId || seededFrom.current === linkedId) {
      return;
    }
    if (models.some((m) => m.id === linkedId)) {
      seededFrom.current = linkedId;
      setSelectedId(linkedId);
    }
  }, [linkedId, models]);

  const refresh = () => {
    queryClient.invalidateQueries({ queryKey: ['models'] });
    queryClient.invalidateQueries({ queryKey: ['model-drift'] });
  };
  const fail = (e: unknown) => message.error(getErrorMessage(e));

  /**
   * PUT is a full replace, so a change travels as the whole registration with one field
   * swapped. Sending a patch would clear the training query, scoring target and thresholds.
   */
  const replaceRegistration = useMutation({
    mutationFn: ({ model, changes }: { model: ModelRegistration; changes: Partial<ModelRegistration> }) =>
      updateModel(model.id as string, { ...model, ...changes }),
    onSuccess: () => {
      message.success('Model updated');
      refresh();
    },
    onError: fail,
  });

  const register = useMutation({
    mutationFn: registerModel,
    onSuccess: (m) => {
      setRegisterOpen(false);
      setDraft({ name: '', modelPath: '', scoringTargetType: DEFAULT_SCORING_TARGET_TYPE });
      setSelectedId(m.id);
      refresh();
    },
    onError: fail,
  });

  const remove = useMutation({
    mutationFn: ({ id, withFile }: { id: string; withFile: boolean }) => deleteModel(id, withFile),
    onSuccess: () => {
      setDeleteOpen(false);
      setSelectedId(undefined);
      refresh();
    },
    onError: fail,
  });

  const rebaseline = useMutation({
    mutationFn: ({ id, query }: { id: string; query: string }) => rebaselineModel(id, query),
    onSuccess: () => {
      setRebaselineOpen(false);
      message.success('Baseline recaptured');
      refresh();
    },
    onError: fail,
  });

  const check = useMutation({
    mutationFn: checkModel,
    onSuccess: () => {
      message.success('Drift check complete');
      refresh();
    },
    onError: fail,
  });

  const explain = useMutation({
    mutationFn: (id: string) => diagnose('model', id),
    onSuccess: (d) => setDiagnosis(d.diagnosis),
    onError: fail,
  });

  const openRebaseline = (model: ModelRegistration) => {
    setRebaselineQuery(model.trainingQuery || '');
    setRebaselineOpen(true);
  };
  const openReplace = (model: ModelRegistration) => {
    setReplacePath(model.modelPath);
    setReplaceOpen(true);
  };
  const openThresholds = (model: ModelRegistration) => {
    setDegraded(model.thresholdDegraded ?? null);
    setDrifting(model.thresholdDrifting ?? null);
    setThresholdsOpen(true);
  };

  const downloadName = selected ? downloadFileName(selected, projectId, upload) : null;

  const featureRows = useMemo(() => Object.entries(selected?.driftByFeature || {})
    .map(([feature, value]) => ({ key: feature, feature, psi: value }))
    .sort((a, b) => b.psi - a.psi), [selected?.driftByFeature]);

  return (
    <div style={{ display: 'flex', gap: 16, padding: 16, alignItems: 'flex-start' }}>
      <Card
        size="small"
        style={{ width: 320, flexShrink: 0 }}
        title={<Space><ExperimentOutlined />Models</Space>}
        extra={canWrite && (
          <Button size="small" type="primary" icon={<PlusOutlined />} onClick={() => setRegisterOpen(true)}>
            Register model
          </Button>
        )}
      >
        {isLoading ? <Spin /> : models.length === 0 ? (
          <Empty description="No models registered in this project" image={Empty.PRESENTED_IMAGE_SIMPLE} />
        ) : (
          <List
            size="small"
            dataSource={models}
            renderItem={(m) => {
              const health = HEALTH[(m.healthState || 'not-monitored') as ModelHealthState];
              return (
                <List.Item
                  role="button"
                  tabIndex={0}
                  aria-pressed={m.id === selectedId}
                  aria-label={`${m.name}, ${health.label}`}
                  onClick={() => setSelectedId(m.id)}
                  onKeyDown={(e) => {
                    // Enter and Space are what a button answers to; without them the detail
                    // panel, and so every action on this page, is mouse-only.
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      setSelectedId(m.id);
                    }
                  }}
                  style={{
                    cursor: 'pointer',
                    background: m.id === selectedId ? 'var(--color-bg-elevated)' : undefined,
                  }}
                >
                  <List.Item.Meta
                    title={<Text strong>{m.name}</Text>}
                    description={<Text type="secondary">Checked {when(m.lastCheckedAt)}</Text>}
                  />
                  <Tag color={health.color}>{health.label}</Tag>
                </List.Item>
              );
            }}
          />
        )}
      </Card>

      <Card size="small" style={{ flex: 1, minWidth: 0 }}>
        {!selected ? (
          <Empty description="Select a model" image={Empty.PRESENTED_IMAGE_SIMPLE} />
        ) : (
          <div data-testid="model-detail">
            <Space align="center" style={{ marginBottom: 12 }}>
              <Title level={4} style={{ margin: 0 }}>{selected.name}</Title>
              <Tag color={HEALTH[(selected.healthState || 'not-monitored') as ModelHealthState].color}>
                {HEALTH[(selected.healthState || 'not-monitored') as ModelHealthState].label}
              </Tag>
            </Space>

            {selected.healthState === 'file-missing' && (
              <Alert
                type="error"
                showIcon
                style={{ marginBottom: 12 }}
                message="The model file no longer resolves"
                description={`Nothing can score with ${selected.modelPath} until the file is back. `
                  + 'Use Replace model file below to point the registration at the file’s new '
                  + 'home, or at a rebuilt copy.'}
              />
            )}
            {selected.healthState === 'learned-baseline' && (
              <Alert
                type="info"
                showIcon
                style={{ marginBottom: 12 }}
                message="Baseline was learned from live scoring data"
                description={'No training query is registered, so the first scoring run supplied the '
                  + 'baseline. That is a weaker reference than training data: it already contains '
                  + 'whatever drift had happened by then. Register the training query and re-baseline '
                  + 'for a reference that means something.'}
              />
            )}
            {selected.healthState === 'owner-lost-access' && (
              <Alert
                type="warning"
                showIcon
                style={{ marginBottom: 12 }}
                message="Monitoring is stopped"
                description={`${selected.registeredBy} is no longer a member of this project, and `
                  + 'a model is monitored as the user who registered it, so nothing runs its '
                  + 'scoring query any more. If they have been added back since, Check drift now '
                  + 'tests that again and puts the model straight back in service with its '
                  + 'baseline and history intact; the unattended sweep leaves a stopped model '
                  + 'alone, so that click is what restarts it. Re-baseline it to monitor it as '
                  + 'yourself instead, which retires the baseline and starts a new one.'}
              />
            )}
            {selected.healthState === 'schema-changed' && (
              <Alert
                type="warning"
                showIcon
                style={{ marginBottom: 12 }}
                message="The scoring target no longer produces the baseline’s columns"
                description="Drift cannot be measured until the columns line up again."
              />
            )}

            <Descriptions size="small" column={2} bordered style={{ marginBottom: 12 }}>
              <Descriptions.Item label="Model file">{selected.modelPath}</Descriptions.Item>
              <Descriptions.Item label="Registered by">
                {selected.registeredBy} on {when(selected.registeredAt)}
              </Descriptions.Item>
              <Descriptions.Item label="Training query">
                {selected.trainingQuery || <Text type="secondary">none registered</Text>}
              </Descriptions.Item>
              <Descriptions.Item label="Scored by">
                {selected.scoringTarget ? (
                  selected.scoringTargetType === 'workflow' ? (
                    <Link to={`/projects/${projectId}/workflows/${selected.scoringTarget}`}>
                      View scoring workflow
                    </Link>
                  ) : (
                    <Link to={`/projects/${projectId}/queries`}>View scoring query</Link>
                  )
                ) : <Text type="secondary">nothing scores with this model</Text>}
              </Descriptions.Item>
              <Descriptions.Item label="Baseline">
                {selected.baseline
                  ? `${selected.baseline.rowCount} rows captured ${when(selected.baseline.capturedAt)}`
                  : <Text type="secondary">not captured</Text>}
              </Descriptions.Item>
              <Descriptions.Item label="Last checked">{when(selected.lastCheckedAt)}</Descriptions.Item>
              <Descriptions.Item label="Drift PSI (worst feature)">
                {psi(selected.driftPsi)}
              </Descriptions.Item>
              <Descriptions.Item label="Thresholds">
                {/* Annotated per value: one override must not relabel the other's default. */}
                {`degraded ${selected.thresholdDegraded ?? DEFAULT_THRESHOLD_DEGRADED}`}
                <Text type="secondary">
                  {selected.thresholdDegraded == null ? ' (shipped default)' : ' (overridden)'}
                </Text>
                {`, drifting ${selected.thresholdDrifting ?? DEFAULT_THRESHOLD_DRIFTING}`}
                <Text type="secondary">
                  {selected.thresholdDrifting == null ? ' (shipped default)' : ' (overridden)'}
                </Text>
              </Descriptions.Item>
            </Descriptions>

            <Title level={5}>Per-feature drift</Title>
            <Paragraph type="secondary" style={{ marginBottom: 8 }}>
              PSI against the training distribution, worst feature first. The model&rsquo;s own PSI is
              the worst feature&rsquo;s, never an average of them.
            </Paragraph>
            {featureRows.length === 0 ? (
              <Text type="secondary">No feature was scored in the last check.</Text>
            ) : (
              <Table
                size="small"
                pagination={false}
                dataSource={featureRows}
                columns={[
                  { title: 'Feature', dataIndex: 'feature', key: 'feature' },
                  { title: 'PSI', dataIndex: 'psi', key: 'psi', render: (v: number) => psi(v) },
                ]}
              />
            )}

            <Title level={5} style={{ marginTop: 16 }}>Drift over time</Title>
            <DriftChart points={points} />

            {diagnosis !== undefined && (
              <Alert
                style={{ marginTop: 12 }}
                type={diagnosis ? 'info' : 'warning'}
                message={diagnosis ? 'Diagnosis' : 'Nothing to explain'}
                description={diagnosis || 'Prospector found no failure to explain here, or it is not '
                  + 'configured on this cluster. Nothing is wrong with the model beyond what this page '
                  + 'already shows.'}
              />
            )}

            {(selected.healthState === 'drifting' || selected.healthState === 'degraded') && (
              <Paragraph type="secondary" style={{ marginTop: 12, marginBottom: 0 }}>
                There is no diagnosis to fetch for drift itself: Prospector explains schema and
                model-file failures, and a check that could not be measured. What moved is in the
                per-feature table above.
              </Paragraph>
            )}

            <Space wrap style={{ marginTop: 16 }}>
              {downloadName ? (
                <Button href={downloadProjectFileUrl(projectId || '', downloadName)}>Download</Button>
              ) : (
                <Tooltip title={downloadRefusal(selected, upload)} mouseEnterDelay={0}>
                  <span>
                    <Button disabled>Download</Button>
                  </span>
                </Tooltip>
              )}
              {isDiagnosable(selected, points) && (
                <Button loading={explain.isPending} onClick={() => explain.mutate(selected.id as string)}>
                  Diagnose
                </Button>
              )}
              {canWrite && (
                <>
                  {/* The disabled Button needs the wrapping span: antd Tooltip binds its
                      listeners to the child, and a disabled button fires no pointer events.
                      A test hovers that span, so keep Tooltip > span > Button as it is. */}
                  <Tooltip title={RETRAIN_DISABLED} mouseEnterDelay={0}>
                    <span>
                      <Button disabled>Retrain</Button>
                    </span>
                  </Tooltip>
                  <Button loading={check.isPending} onClick={() => check.mutate(selected.id as string)}>
                    Check drift now
                  </Button>
                  <Button onClick={() => openRebaseline(selected)}>Re-baseline</Button>
                  <Button onClick={() => openReplace(selected)}>Replace model file</Button>
                  <Button onClick={() => openThresholds(selected)}>Override thresholds</Button>
                  <Button
                    danger
                    onClick={() => {
                      setDeleteFile(false);
                      setDeleteOpen(true);
                    }}
                  >
                    Delete
                  </Button>
                </>
              )}
            </Space>
          </div>
        )}
      </Card>

      <Modal
        open={deleteOpen}
        title={`Unregister ${selected?.name ?? ''}`}
        okText="Unregister"
        okButtonProps={{ danger: true, loading: remove.isPending }}
        onCancel={() => setDeleteOpen(false)}
        onOk={() => selected?.id && remove.mutate({ id: selected.id, withFile: deleteFile })}
      >
        <Paragraph>
          The registration and its drift history go away. The model file is left alone unless you
          say otherwise: it may be shared, or someone else&rsquo;s.
        </Paragraph>
        <Checkbox checked={deleteFile} onChange={(e) => setDeleteFile(e.target.checked)}>
          Also delete the model file
        </Checkbox>
      </Modal>

      <Modal
        open={rebaselineOpen}
        title="Re-baseline"
        okText="Re-baseline now"
        okButtonProps={{ loading: rebaseline.isPending, disabled: !rebaselineQuery.trim() }}
        onCancel={() => setRebaselineOpen(false)}
        onOk={() => {
          // Never send an empty query: the server reads that as "use the stored training query",
          // so emptying the box would silently re-run the old one.
          const query = rebaselineQuery.trim();
          if (selected?.id && query) {
            rebaseline.mutate({ id: selected.id, query });
          }
        }}
      >
        <Paragraph type="secondary">
          This resets the drift signal everyone in the project sees, and the query runs as you.
          {selected?.trainingQuery
            ? ' Editing the query here does not change the registered training query.'
            : ' No training query is registered, so there is nothing to prefill: supply the SQL whose'
              + ' result should become the baseline.'}
        </Paragraph>
        <Input.TextArea
          aria-label="Baseline query"
          rows={5}
          value={rebaselineQuery}
          onChange={(e) => setRebaselineQuery(e.target.value)}
        />
      </Modal>

      <Modal
        open={replaceOpen}
        title="Replace model file"
        okText="Replace"
        okButtonProps={{ loading: replaceRegistration.isPending, disabled: !replacePath.trim() }}
        onCancel={() => setReplaceOpen(false)}
        onOk={() => {
          if (selected && replacePath.trim()) {
            replaceRegistration.mutate(
              { model: selected, changes: { modelPath: replacePath.trim() } },
              { onSuccess: () => setReplaceOpen(false) }
            );
          }
        }}
      >
        <Paragraph type="secondary">
          The training query, scoring target and thresholds are kept as they are.
        </Paragraph>
        <Input
          aria-label="New model file path"
          value={replacePath}
          onChange={(e) => setReplacePath(e.target.value)}
          placeholder="dfs.`uploads`.`churn.pmml`"
        />
      </Modal>

      <Modal
        open={thresholdsOpen}
        title="Override thresholds"
        okText="Save override"
        okButtonProps={{ loading: replaceRegistration.isPending }}
        onCancel={() => setThresholdsOpen(false)}
        onOk={() => {
          if (selected) {
            replaceRegistration.mutate(
              { model: selected, changes: { thresholdDegraded: degraded, thresholdDrifting: drifting } },
              { onSuccess: () => setThresholdsOpen(false) }
            );
          }
        }}
      >
        <Paragraph type="secondary">
          {`These override the shipped defaults of ${DEFAULT_THRESHOLD_DEGRADED} and `
            + `${DEFAULT_THRESHOLD_DRIFTING}. Clear both to go back to them.`}
        </Paragraph>
        <Space>
          <InputNumber
            aria-label="Degraded threshold"
            step={0.01}
            min={0}
            value={degraded}
            onChange={setDegraded}
            placeholder={`${DEFAULT_THRESHOLD_DEGRADED}`}
          />
          <InputNumber
            aria-label="Drifting threshold"
            step={0.01}
            min={0}
            value={drifting}
            onChange={setDrifting}
            placeholder={`${DEFAULT_THRESHOLD_DRIFTING}`}
          />
        </Space>
      </Modal>

      <Modal
        open={registerOpen}
        title="Register a model"
        okText="Register"
        okButtonProps={{ loading: register.isPending, disabled: !draft.name || !draft.modelPath }}
        onCancel={() => setRegisterOpen(false)}
        onOk={() => register.mutate({ ...draft, projectId })}
      >
        <Space direction="vertical" style={{ width: '100%' }}>
          <Input
            aria-label="Model name"
            placeholder="Name"
            value={draft.name}
            onChange={(e) => setDraft({ ...draft, name: e.target.value })}
          />
          <Input
            aria-label="Model file path"
            placeholder="dfs.`uploads`.`churn.pmml`"
            value={draft.modelPath}
            onChange={(e) => setDraft({ ...draft, modelPath: e.target.value })}
          />
          <Input.TextArea
            aria-label="Training query"
            rows={4}
            placeholder="SQL the model was trained on (optional, but the baseline is weaker without it)"
            value={draft.trainingQuery || ''}
            onChange={(e) => setDraft({ ...draft, trainingQuery: e.target.value })}
          />
          <Space>
            <Select<ScoringTargetType>
              aria-label="Scoring target type"
              style={{ width: 140 }}
              value={draft.scoringTargetType || DEFAULT_SCORING_TARGET_TYPE}
              onChange={(v) => setDraft({ ...draft, scoringTargetType: v })}
              options={[
                { value: 'workflow', label: 'Workflow' },
                { value: 'savedQuery', label: 'Saved query' },
              ]}
            />
            <Input
              aria-label="Scoring target"
              placeholder="id of the workflow or saved query that scores"
              value={draft.scoringTarget || ''}
              onChange={(e) => setDraft({ ...draft, scoringTarget: e.target.value })}
            />
          </Space>
        </Space>
      </Modal>
    </div>
  );
}
