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
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import AiExchangeList from './AiExchangeList';
import type { AiHttpExchange } from '../../types/ai';

const exchange: AiHttpExchange = {
  id: 7,
  timestamp: 0,
  label: 'chat',
  durationMs: 42,
  method: 'POST',
  url: 'https://gw.example.com/v1/chat/completions',
  requestHeaders: [{ name: 'Authorization', value: 'Bearer tok-…mnop [30 chars, sha256:1a2b3c4d]' }],
  requestBody: '{"model":"gpt-4o","stream":true}',
  requestBodyBytes: 32,
  requestBodyTruncated: false,
  hops: [
    {
      url: 'https://gw.example.com/v1/chat/completions',
      headers: [{ name: 'Host', value: 'gw.example.com' }],
      proxy: 'DIRECT',
      remoteAddress: 'gw.example.com/10.0.0.5:443',
      protocol: 'h2',
      tlsVersion: 'TLSv1.3',
      status: 401,
    },
  ],
  status: 401,
  statusMessage: 'Unauthorized',
  responseHeaders: [{ name: 'WWW-Authenticate', value: 'Bearer error="invalid_token"' }],
  responseBody: '{"error":"invalid_token"}',
  responseBodyTruncated: false,
  clientSettings: { proxy: 'none - direct connection' },
};

describe('AiExchangeList', () => {
  it('shows an empty state when nothing was captured', () => {
    render(<AiExchangeList exchanges={[]} emptyText="Nothing yet" />);
    expect(screen.getByText('Nothing yet')).toBeInTheDocument();
  });

  it('summarises each exchange and expands to the full request and response', async () => {
    render(<AiExchangeList exchanges={[exchange]} />);
    expect(screen.getByText('401')).toBeInTheDocument();
    expect(screen.getByText('chat')).toBeInTheDocument();

    await userEvent.click(screen.getByText('https://gw.example.com/v1/chat/completions'));
    expect(screen.getByText(/Authorization: Bearer tok-…mnop/)).toBeInTheDocument();
    // JSON bodies are pretty-printed.
    expect(screen.getByText(/"stream": true/)).toBeInTheDocument();
    expect(screen.getByText(/proxy: DIRECT/)).toBeInTheDocument();
    expect(screen.getByText(/WWW-Authenticate: Bearer error="invalid_token"/)).toBeInTheDocument();
  });
});
