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
import { useState } from 'react';
import { Alert, Button, Input, Select, Space, Table, Tag, Tooltip, Typography, message } from 'antd';
import { PlusOutlined, ReloadOutlined, UndoOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  getLogLevels,
  resetAllLogLevels,
  resetLogLevel,
  setLogLevel,
  type LoggerLevel,
} from '../../api/logs';
import { getErrorMessage } from '../../api/client';

const QUERY_KEY = ['logLevels'];
const VERBOSE_LEVELS = new Set(['TRACE', 'DEBUG']);
const NOISY_LOGGERS = new Set(['ROOT', 'org.apache.drill']);

/**
 * Preferences section for changing logger levels on the running Drillbit.
 * Changes apply only to the node serving the UI and last until it restarts.
 */
export default function LogLevelsBody() {
  const queryClient = useQueryClient();
  const [newLogger, setNewLogger] = useState('');
  const [newLevel, setNewLevel] = useState('DEBUG');

  const { data, isLoading, error, refetch, isFetching } = useQuery({
    queryKey: QUERY_KEY,
    queryFn: getLogLevels,
  });

  const invalidate = () => queryClient.invalidateQueries({ queryKey: QUERY_KEY });
  const onError = (err: unknown) => message.error(getErrorMessage(err));

  const setMutation = useMutation({
    mutationFn: ({ logger, level }: { logger: string; level: string }) => setLogLevel(logger, level),
    onSuccess: (result) => {
      if (VERBOSE_LEVELS.has(result.effectiveLevel) && NOISY_LOGGERS.has(result.name)) {
        message.warning(`${result.name} is now at ${result.effectiveLevel}. This can grow the log quickly.`);
      } else {
        message.success(`${result.name} set to ${result.effectiveLevel}`);
      }
      invalidate();
    },
    onError,
  });

  const resetMutation = useMutation({
    mutationFn: resetLogLevel,
    onSuccess: (result) => {
      message.success(`${result.name} reset to ${result.effectiveLevel}`);
      invalidate();
    },
    onError,
  });

  const resetAllMutation = useMutation({
    mutationFn: resetAllLogLevels,
    onSuccess: () => {
      message.success('All log levels reset');
      invalidate();
    },
    onError,
  });

  const levels = data?.levels ?? [];
  const loggers = data?.loggers ?? [];
  const anyModified = loggers.some((l) => l.modified);

  const handleAdd = () => {
    const name = newLogger.trim();
    if (!name) {
      return;
    }
    setMutation.mutate(
      { logger: name, level: newLevel },
      { onSuccess: () => setNewLogger('') },
    );
  };

  if (error) {
    return (
      <div className="settings-body">
        <Alert type="error" showIcon message="Could not load log levels" description={getErrorMessage(error)} />
      </div>
    );
  }

  const columns = [
    {
      title: 'Logger',
      dataIndex: 'name',
      key: 'name',
      render: (name: string, row: LoggerLevel) => (
        <Space size={6}>
          <code>{name}</code>
          {row.modified && <Tag color="orange">changed</Tag>}
        </Space>
      ),
    },
    {
      title: 'Level',
      key: 'level',
      width: 150,
      render: (_: unknown, row: LoggerLevel) => (
        <Select
          size="small"
          style={{ width: 130 }}
          value={row.level ?? undefined}
          placeholder={`inherit (${row.effectiveLevel})`}
          options={levels.map((l) => ({ value: l, label: l }))}
          disabled={setMutation.isPending}
          onChange={(level: string) => setMutation.mutate({ logger: row.name, level })}
        />
      ),
    },
    {
      title: 'Default',
      dataIndex: 'defaultLevel',
      key: 'defaultLevel',
      width: 110,
      render: (level: string | null) => level ?? <Typography.Text type="secondary">inherit</Typography.Text>,
    },
    {
      title: '',
      key: 'actions',
      width: 48,
      render: (_: unknown, row: LoggerLevel) => (
        <Tooltip title="Reset to default">
          <Button
            size="small"
            type="text"
            icon={<UndoOutlined />}
            aria-label={`Reset ${row.name}`}
            disabled={!row.modified || resetMutation.isPending}
            onClick={() => resetMutation.mutate(row.name)}
          />
        </Tooltip>
      ),
    },
  ];

  return (
    <div className="settings-body">
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="Changes apply only to this Drillbit and are lost when it restarts."
      />

      <Space.Compact style={{ width: '100%', marginBottom: 16 }}>
        <Input
          placeholder="Logger or package, e.g. org.apache.drill.exec.store"
          value={newLogger}
          onChange={(e) => setNewLogger(e.target.value)}
          onPressEnter={handleAdd}
          aria-label="Logger name"
        />
        <Select
          style={{ width: 120 }}
          value={newLevel}
          onChange={setNewLevel}
          options={levels.map((l) => ({ value: l, label: l }))}
          aria-label="Level for new logger"
        />
        <Button
          type="primary"
          icon={<PlusOutlined />}
          onClick={handleAdd}
          disabled={!newLogger.trim()}
          loading={setMutation.isPending}
        >
          Set
        </Button>
      </Space.Compact>

      <Table<LoggerLevel>
        size="small"
        rowKey="name"
        columns={columns}
        dataSource={loggers}
        loading={isLoading}
        pagination={false}
      />

      <div className="settings-body-actions">
        <Button icon={<ReloadOutlined />} onClick={() => refetch()} loading={isFetching && !isLoading}>
          Refresh
        </Button>
        <Button
          danger
          icon={<UndoOutlined />}
          disabled={!anyModified}
          loading={resetAllMutation.isPending}
          onClick={() => resetAllMutation.mutate()}
        >
          Reset all
        </Button>
      </div>
    </div>
  );
}
