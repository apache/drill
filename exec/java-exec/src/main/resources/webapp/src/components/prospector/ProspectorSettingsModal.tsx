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
import { useState, useEffect, useCallback } from 'react';
import {
  Modal,
  Form,
  Input,
  AutoComplete,
  Select,
  Switch,
  Slider,
  InputNumber,
  Button,
  message,
  Alert,
  Collapse,
  Space,
  Divider,
  Typography,
} from 'antd';
import {
  getAiConfig,
  updateAiConfig,
  testAiConfig,
  getAiProviders,
  getAiDebugRequests,
  clearAiDebugRequests,
} from '../../api/ai';
import type { AiConfig, AiHttpExchange, AiProvider, ValidationResult } from '../../types/ai';
import AiExchangeList from './AiExchangeList';

const { TextArea } = Input;

// ponytail: static per-provider model lists. Upgrade path = backend /models fetch
// (needs the API key), if/when keeping these current by hand gets annoying.
// The model field stays an AutoComplete, so custom/self-hosted names still work.
const MODEL_OPTIONS: Record<string, string[]> = {
  openai: ['gpt-4o', 'gpt-4o-mini', 'gpt-4-turbo', 'o1', 'o1-mini'],
  anthropic: [
    'claude-opus-4-8',
    'claude-sonnet-5',
    'claude-sonnet-4-6',
    'claude-haiku-4-5',
  ],
};

const DEFAULT_MODELS: Record<string, string> = {
  openai: 'gpt-4o',
  anthropic: 'claude-sonnet-5',
};

interface BodyProps {
  /** Called after a successful save. May close the host modal/sheet. */
  onSaved?: () => void;
  /** Show a "Cancel" button alongside Save/Test. */
  showCancel?: boolean;
  onCancel?: () => void;
}

/**
 * The form body — usable inside the standalone modal or the consolidated Preferences sheet.
 */
export function ProspectorSettingsBody({ onSaved, showCancel, onCancel }: BodyProps) {
  const [form] = Form.useForm();
  const selectedProvider = Form.useWatch('provider', form);
  const [loading, setLoading] = useState(false);
  const [testing, setTesting] = useState(false);
  const [providers, setProviders] = useState<AiProvider[]>([]);
  const [config, setConfig] = useState<AiConfig | null>(null);
  const [testResult, setTestResult] = useState<ValidationResult | null>(null);
  const [debugRequests, setDebugRequests] = useState<AiHttpExchange[]>([]);
  const [debugLoading, setDebugLoading] = useState(false);

  const loadDebugRequests = useCallback(async () => {
    setDebugLoading(true);
    try {
      setDebugRequests(await getAiDebugRequests());
    } catch {
      message.error('Failed to load captured AI requests');
    } finally {
      setDebugLoading(false);
    }
  }, []);

  const clearDebugRequests = useCallback(async () => {
    try {
      await clearAiDebugRequests();
      setDebugRequests([]);
    } catch {
      message.error('Failed to clear captured AI requests');
    }
  }, []);

  const loadConfig = useCallback(async () => {
    try {
      const cfg = await getAiConfig();
      setConfig(cfg);

      // Stringify JSON fields for textarea display
      const customHeadersStr = cfg.customHeaders ? JSON.stringify(cfg.customHeaders, null, 2) : '';
      const additionalParametersStr = cfg.additionalParameters ? JSON.stringify(cfg.additionalParameters, null, 2) : '';

      form.setFieldsValue({
        provider: cfg.provider || 'openai',
        apiEndpoint: cfg.apiEndpoint || '',
        model: cfg.model || '',
        maxTokens: cfg.maxTokens || 4096,
        temperature: cfg.temperature ?? 0.7,
        enabled: cfg.enabled || false,
        systemPrompt: cfg.systemPrompt || '',
        sendDataToAi: cfg.sendDataToAi ?? true,
        maxToolRounds: cfg.maxToolRounds || 15,

        // Network Configuration
        customHeaders: customHeadersStr,
        proxyUrl: cfg.proxyUrl || '',
        proxyUsername: cfg.proxyUsername || '',
        connectTimeoutSeconds: cfg.connectTimeoutSeconds || 30,
        readTimeoutSeconds: cfg.readTimeoutSeconds || 120,
        writeTimeoutSeconds: cfg.writeTimeoutSeconds || 30,

        // SSL/TLS Configuration
        keystorePath: cfg.keystorePath || '',
        keystoreType: cfg.keystoreType || 'JKS',
        truststorePath: cfg.truststorePath || '',
        truststoreType: cfg.truststoreType || 'JKS',
        verifySSL: cfg.verifySSL !== false,

        // Additional Request Parameters
        additionalParameters: additionalParametersStr,

        // Custom API Format
        requestTemplate: cfg.requestTemplate || '',
        responseMapping: cfg.responseMapping || '',

        // OAuth2 gateway. consumerSecret is write-only, so it loads blank.
        authUrl: cfg.authUrl || '',
        consumerKey: cfg.consumerKey || '',
        clientId: cfg.clientId || '',
        usecaseId: cfg.usecaseId || '',
        clientCertPath: cfg.clientCertPath || '',
        gatewayHeaders: cfg.gatewayHeaders ? JSON.stringify(cfg.gatewayHeaders, null, 2) : '',

        debugMode: cfg.debugMode ?? false,
      });
    } catch {
      message.error('Failed to load AI configuration. Admin access required.');
    }
  }, [form]);

  const loadProviders = useCallback(async () => {
    try {
      const provs = await getAiProviders();
      setProviders(provs);
    } catch {
      setProviders([
        { id: 'openai', displayName: 'OpenAI Compatible' },
        { id: 'anthropic', displayName: 'Anthropic Claude' },
        { id: 'oauth2', displayName: 'OAuth2 Gateway' },
      ]);
    }
  }, []);

  useEffect(() => {
    loadConfig();
    loadProviders();
  }, [loadConfig, loadProviders]);

  const handleSave = useCallback(async () => {
    try {
      const values = await form.validateFields();
      setLoading(true);

      // Parse JSON fields
      let customHeaders = undefined;
      if (values.customHeaders && typeof values.customHeaders === 'string') {
        try {
          customHeaders = values.customHeaders ? JSON.parse(values.customHeaders) : undefined;
        } catch {
          message.error('Invalid JSON in Custom Headers');
          return;
        }
      }

      let additionalParameters = undefined;
      if (values.additionalParameters && typeof values.additionalParameters === 'string') {
        try {
          additionalParameters = values.additionalParameters ? JSON.parse(values.additionalParameters) : undefined;
        } catch {
          message.error('Invalid JSON in Additional Parameters');
          return;
        }
      }

      let gatewayHeaders = undefined;
      if (values.gatewayHeaders && typeof values.gatewayHeaders === 'string') {
        try {
          gatewayHeaders = JSON.parse(values.gatewayHeaders);
        } catch {
          message.error('Invalid JSON in Gateway Headers');
          return;
        }
      }

      await updateAiConfig({
        provider: values.provider,
        apiEndpoint: values.apiEndpoint || undefined,
        apiKey: values.apiKey || undefined,
        model: values.model,
        maxTokens: values.maxTokens,
        temperature: values.temperature,
        enabled: values.enabled,
        systemPrompt: values.systemPrompt || undefined,
        sendDataToAi: values.sendDataToAi,
        maxToolRounds: values.maxToolRounds,

        // Network Configuration
        customHeaders,
        proxyUrl: values.proxyUrl || undefined,
        proxyUsername: values.proxyUsername || undefined,
        proxyPassword: values.proxyPassword || undefined,
        connectTimeoutSeconds: values.connectTimeoutSeconds || undefined,
        readTimeoutSeconds: values.readTimeoutSeconds || undefined,
        writeTimeoutSeconds: values.writeTimeoutSeconds || undefined,

        // SSL/TLS Configuration
        keystorePath: values.keystorePath ?? '',
        keystorePassword: values.keystorePassword || undefined,
        keystoreType: values.keystoreType || undefined,
        truststorePath: values.truststorePath ?? '',
        truststorePassword: values.truststorePassword || undefined,
        truststoreType: values.truststoreType || undefined,
        verifySSL: values.verifySSL,

        // Additional Request Parameters
        additionalParameters,

        // Custom API Format
        requestTemplate: values.requestTemplate || undefined,
        responseMapping: values.responseMapping || undefined,

        // OAuth2 gateway
        authUrl: values.authUrl || undefined,
        consumerKey: values.consumerKey || undefined,
        consumerSecret: values.consumerSecret || undefined,
        clientId: values.clientId || undefined,
        usecaseId: values.usecaseId || undefined,
        clientCertPath: values.clientCertPath ?? '',
        gatewayHeaders,

        debugMode: values.debugMode ?? false,
      });
      message.success('AI configuration saved');
      onSaved?.();
    } catch (err) {
      if (err && typeof err === 'object' && 'errorFields' in err) {
        return;
      }
      message.error('Failed to save AI configuration');
    } finally {
      setLoading(false);
    }
  }, [form, onSaved]);

  const handleTest = useCallback(async () => {
    try {
      const values = await form.validateFields();
      setTesting(true);
      setTestResult(null);

      // Parse JSON fields for test
      let customHeaders = undefined;
      if (values.customHeaders) {
        try {
          customHeaders = JSON.parse(values.customHeaders);
        } catch {
          setTestResult({ success: false, message: 'Invalid JSON in Custom Headers' });
          return;
        }
      }

      let additionalParameters = undefined;
      if (values.additionalParameters) {
        try {
          additionalParameters = JSON.parse(values.additionalParameters);
        } catch {
          setTestResult({ success: false, message: 'Invalid JSON in Additional Parameters' });
          return;
        }
      }

      let gatewayHeaders = undefined;
      if (values.gatewayHeaders) {
        try {
          gatewayHeaders = JSON.parse(values.gatewayHeaders);
        } catch {
          setTestResult({ success: false, message: 'Invalid JSON in Gateway Headers' });
          return;
        }
      }

      const result = await testAiConfig({
        provider: values.provider,
        apiEndpoint: values.apiEndpoint || undefined,
        apiKey: values.apiKey || undefined,
        model: values.model,
        customHeaders,
        proxyUrl: values.proxyUrl || undefined,
        proxyUsername: values.proxyUsername || undefined,
        proxyPassword: values.proxyPassword || undefined,
        connectTimeoutSeconds: values.connectTimeoutSeconds || undefined,
        readTimeoutSeconds: values.readTimeoutSeconds || undefined,
        writeTimeoutSeconds: values.writeTimeoutSeconds || undefined,
        keystorePath: values.keystorePath ?? '',
        keystorePassword: values.keystorePassword || undefined,
        keystoreType: values.keystoreType || undefined,
        truststorePath: values.truststorePath ?? '',
        truststorePassword: values.truststorePassword || undefined,
        truststoreType: values.truststoreType || undefined,
        verifySSL: values.verifySSL,
        additionalParameters,
        requestTemplate: values.requestTemplate || undefined,
        responseMapping: values.responseMapping || undefined,
        authUrl: values.authUrl || undefined,
        consumerKey: values.consumerKey || undefined,
        consumerSecret: values.consumerSecret || undefined,
        clientId: values.clientId || undefined,
        usecaseId: values.usecaseId || undefined,
        clientCertPath: values.clientCertPath ?? '',
        gatewayHeaders,
      });
      setTestResult(result);
    } catch (err) {
      setTestResult({
        success: false,
        message: 'Test failed',
        details: err instanceof Error ? err.message : String(err),
      });
    } finally {
      setTesting(false);
    }
  }, [form]);

  return (
    <div className="settings-body">
      {testResult && (
        <Alert
          type={testResult.success ? 'success' : 'error'}
          message={testResult.message}
          description={
            (!testResult.success && testResult.details) || testResult.exchanges?.length ? (
              <Collapse
                ghost
                size="small"
                items={[
                  ...(!testResult.success && testResult.details
                    ? [
                        {
                          key: 'details',
                          label: 'Details',
                          children: (
                            <pre
                              style={{
                                whiteSpace: 'pre-wrap',
                                wordBreak: 'break-word',
                                margin: 0,
                                fontSize: 12,
                                fontFamily: 'monospace',
                              }}
                            >
                              {testResult.details}
                            </pre>
                          ),
                        },
                      ]
                    : []),
                  ...(testResult.exchanges?.length
                    ? [
                        {
                          key: 'exchanges',
                          label: `What was sent (${testResult.exchanges.length} request${
                            testResult.exchanges.length === 1 ? '' : 's'
                          })`,
                          children: <AiExchangeList exchanges={testResult.exchanges} />,
                        },
                      ]
                    : []),
                ]}
              />
            ) : undefined
          }
          showIcon
          closable
          onClose={() => setTestResult(null)}
          style={{ marginBottom: 16 }}
        />
      )}

      <Form
        form={form}
        layout="vertical"
        onValuesChange={(changed) => {
          // When the provider changes, swap in that provider's default model — but only
          // if the current model is empty or is another provider's default, so we never
          // clobber a model the user typed by hand.
          if (changed.provider) {
            const current = form.getFieldValue('model');
            if (!current || Object.values(DEFAULT_MODELS).includes(current)) {
              form.setFieldsValue({ model: DEFAULT_MODELS[changed.provider] ?? '' });
            }
          }
        }}
        initialValues={{
          provider: 'openai',
          maxTokens: 4096,
          temperature: 0.7,
          enabled: false,
          sendDataToAi: true,
          maxToolRounds: 15,
        }}
      >
        <Form.Item name="enabled" label="Enable Prospector" valuePropName="checked">
          <Switch />
        </Form.Item>

        <Form.Item name="provider" label="LLM Provider" rules={[{ required: true }]}>
          <Select>
            {providers.map((p) => (
              <Select.Option key={p.id} value={p.id}>
                {p.displayName}
              </Select.Option>
            ))}
          </Select>
        </Form.Item>

        <Form.Item name="apiEndpoint" label="API Endpoint" help="Leave empty for default endpoint">
          <Input placeholder="https://api.openai.com/v1" />
        </Form.Item>

        <Form.Item
          name="apiKey"
          label="API Key"
          help={config?.apiKeySet ? 'API key is set. Enter a new value to change it.' : undefined}
        >
          <Input.Password placeholder={config?.apiKeySet ? '(unchanged)' : 'Enter API key'} />
        </Form.Item>

        {selectedProvider === 'oauth2' && (
          <>
            <Divider orientation="left">OAuth2 Gateway (client-credentials + mTLS)</Divider>
            <Form.Item
              name="authUrl"
              label="Auth URL"
              help="OAuth2 client-credentials token endpoint (called with Basic auth)"
            >
              <Input placeholder="https://.../oauth2/v1/token" />
            </Form.Item>
            <Form.Item name="consumerKey" label="Consumer Key">
              <Input placeholder="Consumer Key (used with the secret for Basic auth)" />
            </Form.Item>
            <Form.Item
              name="consumerSecret"
              label="Consumer Secret"
              help={config?.consumerSecretSet ? 'Secret is set. Enter a new value to change it.' : undefined}
            >
              <Input.Password
                autoComplete="new-password"
                placeholder={config?.consumerSecretSet ? '(unchanged)' : 'Enter consumer secret'}
              />
            </Form.Item>
            <Form.Item name="clientId" label="Client ID" help="Available to gateway headers as {clientId}">
              <Input />
            </Form.Item>
            <Form.Item name="usecaseId" label="Usecase ID" help="Available to gateway headers as {usecaseId}">
              <Input />
            </Form.Item>
            <Form.Item
              name="clientCertPath"
              label="Client Certificate (PEM)"
              help="Path on the Drillbit host to the client cert + PKCS#8 key for mTLS"
            >
              <Input placeholder="/etc/drill/gateway-client.pem" />
            </Form.Item>
            <Form.Item
              name="gatewayHeaders"
              label="Gateway Headers (JSON)"
              help="Header name → value template. Placeholders: {token}, {uuid}, {timestamp}, {apiKey}, {clientId}, {usecaseId}, {model}. Leave blank for the default mapping."
            >
              <TextArea
                rows={7}
                placeholder={'{\n  "Authorization": "Bearer {token}",\n  "api-key": "{apiKey}",\n  "x-request-id": "{uuid}"\n}'}
              />
            </Form.Item>
          </>
        )}

        <Form.Item name="model" label="Model" rules={[{ required: true }]}>
          <AutoComplete
            options={(MODEL_OPTIONS[selectedProvider] ?? []).map((m) => ({ value: m }))}
            filterOption={(input, option) =>
              (option?.value ?? '').toLowerCase().includes(input.toLowerCase())
            }
            placeholder="Select a model or type a custom name (e.g. gpt-4o, claude-sonnet-5, llama3)"
          />
        </Form.Item>

        <Form.Item name="maxTokens" label="Max Tokens">
          <InputNumber min={100} max={128000} style={{ width: '100%' }} />
        </Form.Item>

        <Form.Item name="temperature" label="Temperature">
          <Slider min={0} max={2} step={0.1} marks={{ 0: '0', 1: '1', 2: '2' }} />
        </Form.Item>

        <Form.Item name="systemPrompt" label="Custom System Prompt">
          <TextArea rows={3} placeholder="Additional instructions for the AI assistant..." />
        </Form.Item>

        <Form.Item
          name="sendDataToAi"
          label="Send Data Samples to AI"
          valuePropName="checked"
          help="When enabled, a sample of query result rows is included when optimizing queries."
        >
          <Switch />
        </Form.Item>

        <Form.Item
          name="maxToolRounds"
          label="Max Tool Rounds"
          help="Maximum number of tool call rounds per message."
        >
          <InputNumber min={1} max={50} style={{ width: '100%' }} />
        </Form.Item>

        {/* Additional Request Parameters Section */}
        <Collapse
          ghost
          items={[
            {
              key: 'params',
              label: 'Additional Request Parameters',
              children: (
                <>
                  <Alert
                    message="Static key-value pairs sent with every API request"
                    type="info"
                    style={{ marginBottom: 16 }}
                  />
                  <Form.Item
                    name="additionalParameters"
                    label="Parameters (JSON)"
                    help="Enter as JSON object, e.g., {tenant_id: abc123, environment: production}"
                  >
                    <TextArea rows={4} placeholder='{"tenant_id": "abc123"}' />
                  </Form.Item>
                </>
              ),
            },
          ]}
        />

        {/* Network Configuration Section */}
        <Collapse
          ghost
          items={[
            {
              key: 'network',
              label: 'Network Configuration',
              children: (
                <>
                  <Form.Item name="proxyUrl" label="HTTP Proxy URL">
                    <Input placeholder="http://proxy.example.com:8080" />
                  </Form.Item>

                  <Form.Item name="proxyUsername" label="Proxy Username">
                    <Input autoComplete="off" />
                  </Form.Item>

                  <Form.Item name="proxyPassword" label="Proxy Password">
                    <Input.Password autoComplete="new-password" />
                  </Form.Item>

                  <Form.Item label="Timeouts (seconds)">
                    <Space>
                      <Form.Item name="connectTimeoutSeconds" noStyle>
                        <InputNumber min={1} max={300} placeholder="Connect (30)" />
                      </Form.Item>
                      <span>Connect</span>
                      <Form.Item name="readTimeoutSeconds" noStyle>
                        <InputNumber min={1} max={600} placeholder="Read (120)" />
                      </Form.Item>
                      <span>Read</span>
                      <Form.Item name="writeTimeoutSeconds" noStyle>
                        <InputNumber min={1} max={300} placeholder="Write (30)" />
                      </Form.Item>
                      <span>Write</span>
                    </Space>
                  </Form.Item>
                </>
              ),
            },
          ]}
        />

        {/* SSL/TLS Configuration Section */}
        <Collapse
          ghost
          items={[
            {
              key: 'ssl',
              label: 'SSL/TLS Configuration',
              children: (
                <>
                  <Form.Item
                    name="verifySSL"
                    label="Verify SSL Certificates"
                    valuePropName="checked"
                    help="Disable only for testing with self-signed certificates"
                  >
                    <Switch />
                  </Form.Item>

                  <Divider orientation="left" plain>
                    Custom CA Certificate (Truststore)
                  </Divider>

                  <Form.Item
                    name="truststorePath"
                    label="Truststore Path"
                    help="Absolute path on the Drillbit host to a truststore (JKS/PKCS12) or a PEM CA bundle (BEGIN CERTIFICATE blocks, like Python's verify=). PEM is auto-detected; no password/type needed."
                  >
                    <Input placeholder="/opt/drill/certs/ca-bundle.pem" />
                  </Form.Item>

                  <Form.Item name="truststorePassword" label="Truststore Password">
                    <Input.Password autoComplete="new-password" />
                  </Form.Item>

                  <Form.Item name="truststoreType" label="Truststore Type">
                    <Select>
                      <Select.Option value="JKS">JKS</Select.Option>
                      <Select.Option value="PKCS12">PKCS12</Select.Option>
                    </Select>
                  </Form.Item>

                  <Divider orientation="left" plain>
                    Client Certificate (mTLS)
                  </Divider>

                  <Form.Item
                    name="keystorePath"
                    label="Keystore Path"
                    help="Absolute path to client certificate keystore"
                  >
                    <Input placeholder="/opt/drill/certs/client-keystore.jks" />
                  </Form.Item>

                  <Form.Item name="keystorePassword" label="Keystore Password">
                    <Input.Password autoComplete="new-password" />
                  </Form.Item>

                  <Form.Item name="keystoreType" label="Keystore Type">
                    <Select>
                      <Select.Option value="JKS">JKS</Select.Option>
                      <Select.Option value="PKCS12">PKCS12</Select.Option>
                    </Select>
                  </Form.Item>
                </>
              ),
            },
          ]}
        />

        {/* Custom Headers Section */}
        <Collapse
          ghost
          items={[
            {
              key: 'headers',
              label: 'Custom HTTP Headers',
              children: (
                <>
                  <Alert
                    message="Headers sent with every API request (e.g., X-Tenant-ID, X-Environment)"
                    type="info"
                    style={{ marginBottom: 16 }}
                  />
                  <Form.Item
                    name="customHeaders"
                    label="Headers (JSON)"
                    help="Enter as JSON object, e.g., {X-Tenant-ID: tenant123}"
                  >
                    <TextArea rows={4} placeholder='{"X-Tenant-ID": "tenant123"}' />
                  </Form.Item>
                </>
              ),
            },
          ]}
        />

        {/* Custom API Format Section (only show for enterprise provider) */}
        {form.getFieldValue('provider') === 'enterprise' && (
          <Collapse
            ghost
            items={[
              {
                key: 'custom-api',
                label: 'Custom API Format',
                children: (
                  <>
                    <Form.Item
                      name="requestTemplate"
                      label="Request Template (JSON)"
                      help="Template for custom API request format. Supports: {model}, {temperature}, {maxTokens}, {messages}, {tools}"
                      rules={[
                        { required: true, message: 'Request template is required for enterprise provider' },
                      ]}
                    >
                      <TextArea rows={6} placeholder='{"query": "{messages}", "model": "{model}"}' />
                    </Form.Item>

                    <Form.Item
                      name="responseMapping"
                      label="Response Mapping (JSONPath)"
                      help="Map custom API response to standard format (optional). Example: contentPath: $.data.text, donePath: $.data.finish_reason"
                    >
                      <TextArea
                        rows={4}
                        placeholder='{"contentPath": "$.data.text", "donePath": "$.data.finish_reason"}'
                      />
                    </Form.Item>
                  </>
                ),
              },
            ]}
          />
        )}
        {/* Debug Section */}
        <Collapse
          ghost
          onChange={(keys) => {
            if ((Array.isArray(keys) ? keys : [keys]).includes('debug')) {
              loadDebugRequests();
            }
          }}
          items={[
            {
              key: 'debug',
              label: 'Debug',
              children: (
                <>
                  <Form.Item
                    name="debugMode"
                    label="Capture AI requests"
                    valuePropName="checked"
                    help="Records every request Drill sends to the AI provider (chat, workflows, token calls) so you can see exactly what was sent and what came back. Keys and tokens are masked; request bodies include prompts and any query data sent to the AI. Kept in memory on this Drillbit only (last 25). Test Connection always shows its own requests."
                  >
                    <Switch />
                  </Form.Item>
                  <Space style={{ marginBottom: 8 }}>
                    <Typography.Text strong>Recent AI requests</Typography.Text>
                    <Button size="small" onClick={loadDebugRequests} loading={debugLoading}>
                      Refresh
                    </Button>
                    <Button size="small" onClick={clearDebugRequests} disabled={debugRequests.length === 0}>
                      Clear
                    </Button>
                  </Space>
                  <AiExchangeList
                    exchanges={debugRequests}
                    emptyText="No requests captured yet. Turn on capture, save, then send a Prospector message."
                  />
                </>
              ),
            },
          ]}
        />
      </Form>

      <div className="settings-body-actions">
        {showCancel && <Button onClick={onCancel}>Cancel</Button>}
        <Button onClick={handleTest} loading={testing}>Test Connection</Button>
        <Button type="primary" onClick={handleSave} loading={loading}>Save</Button>
      </div>
    </div>
  );
}

interface ProspectorSettingsModalProps {
  open: boolean;
  onClose: () => void;
}

export default function ProspectorSettingsModal({ open, onClose }: ProspectorSettingsModalProps) {
  return (
    <Modal title="Prospector Settings" open={open} onCancel={onClose} width={720} footer={null} destroyOnClose>
      <ProspectorSettingsBody onSaved={onClose} showCancel onCancel={onClose} />
    </Modal>
  );
}
