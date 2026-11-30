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
import type { CSSProperties, ReactNode } from 'react';
import { Button, Collapse, Empty, Tag, Typography, message } from 'antd';
import type { AiHttpExchange, AiHttpHeader } from '../../types/ai';

const preStyle: CSSProperties = {
  whiteSpace: 'pre-wrap',
  wordBreak: 'break-word',
  margin: 0,
  fontSize: 12,
  fontFamily: 'monospace',
  maxHeight: 320,
  overflow: 'auto',
};

/** Pretty-print JSON bodies; leave anything else as-is. */
function formatBody(body?: string): string {
  if (!body) {
    return '(empty)';
  }
  try {
    return JSON.stringify(JSON.parse(body), null, 2);
  } catch {
    return body;
  }
}

function formatHeaders(headers?: AiHttpHeader[]): string {
  if (!headers || headers.length === 0) {
    return '(none)';
  }
  return headers.map((h) => `${h.name}: ${h.value}`).join('\n');
}

function statusTag(ex: AiHttpExchange) {
  if (ex.status === undefined || ex.status === null) {
    return <Tag color="red">no response</Tag>;
  }
  const color = ex.status < 300 ? 'green' : ex.status < 500 ? 'orange' : 'red';
  return <Tag color={color}>{ex.status}</Tag>;
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div style={{ marginBottom: 12 }}>
      <Typography.Text strong style={{ fontSize: 12 }}>
        {title}
      </Typography.Text>
      {children}
    </div>
  );
}

function ExchangeDetail({ ex }: { ex: AiHttpExchange }) {
  const copy = () => {
    navigator.clipboard
      .writeText(JSON.stringify(ex, null, 2))
      .then(() => message.success('Copied (secrets are already masked)'))
      .catch(() => message.error('Could not copy to clipboard'));
  };

  return (
    <>
      {ex.error && (
        <Section title="Error (no response received)">
          <pre style={{ ...preStyle, color: '#cf1322' }}>{ex.error}</pre>
        </Section>
      )}
      <Section title="Request">
        <pre style={preStyle}>{`${ex.method} ${ex.url}\n${formatHeaders(ex.requestHeaders)}`}</pre>
      </Section>
      <Section
        title={`Request body${ex.requestBodyBytes !== undefined ? ` (${ex.requestBodyBytes} bytes)` : ''}${
          ex.requestBodyTruncated ? ' — truncated' : ''
        }`}
      >
        <pre style={preStyle}>{formatBody(ex.requestBody)}</pre>
      </Section>
      {ex.hops.map((hop, i) => (
        <Section key={i} title={`On the wire${ex.hops.length > 1 ? ` — attempt ${i + 1} of ${ex.hops.length}` : ''}`}>
          <pre style={preStyle}>
            {[
              `${hop.url}  →  ${hop.status ?? '(no response)'}`,
              `proxy: ${hop.proxy ?? '?'}   remote: ${hop.remoteAddress ?? '?'}   protocol: ${hop.protocol ?? '?'}`,
              hop.tlsVersion ? `TLS: ${hop.tlsVersion} ${hop.cipherSuite ?? ''}` : 'TLS: (none)',
              ...(hop.peerCertificates ?? []).map((c, n) => `cert[${n}]: ${c}`),
              '',
              formatHeaders(hop.headers),
            ].join('\n')}
          </pre>
        </Section>
      ))}
      {ex.status !== undefined && ex.status !== null && (
        <>
          <Section title={`Response ${ex.status} ${ex.statusMessage ?? ''}`}>
            <pre style={preStyle}>{formatHeaders(ex.responseHeaders)}</pre>
          </Section>
          <Section title={`Response body${ex.responseBodyTruncated ? ' — truncated' : ''}`}>
            <pre style={preStyle}>{formatBody(ex.responseBody)}</pre>
          </Section>
        </>
      )}
      <Section title="Client settings">
        <pre style={preStyle}>
          {Object.entries(ex.clientSettings ?? {})
            .map(([k, v]) => `${k}: ${v}`)
            .join('\n')}
        </pre>
      </Section>
      <Button size="small" onClick={copy}>
        Copy as JSON
      </Button>
    </>
  );
}

interface Props {
  exchanges: AiHttpExchange[];
  emptyText?: string;
}

/** Collapsible list of captured AI HTTP exchanges, one panel per request. */
export default function AiExchangeList({ exchanges, emptyText }: Props) {
  if (exchanges.length === 0) {
    return <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description={emptyText ?? 'No requests captured'} />;
  }
  return (
    <Collapse
      size="small"
      items={exchanges.map((ex) => ({
        key: String(ex.id),
        label: (
          <span style={{ fontSize: 12 }}>
            {statusTag(ex)}
            <Tag>{ex.label}</Tag>
            <Typography.Text code style={{ fontSize: 11 }}>
              {ex.method}
            </Typography.Text>{' '}
            <span style={{ wordBreak: 'break-all' }}>{ex.url}</span>
            <Typography.Text type="secondary" style={{ marginLeft: 8 }}>
              {ex.durationMs} ms · {new Date(ex.timestamp).toLocaleTimeString()}
            </Typography.Text>
          </span>
        ),
        children: <ExchangeDetail ex={ex} />,
      }))}
    />
  );
}
