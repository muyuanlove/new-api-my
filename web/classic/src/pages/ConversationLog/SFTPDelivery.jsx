/*
Copyright (C) 2025 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/

import React from 'react';
import {
  Banner,
  Button,
  Card,
  Input,
  Progress,
  Switch,
  Tag,
  Typography,
} from '@douyinfe/semi-ui';
import { IconRefresh } from '@douyinfe/semi-icons';
import { useTranslation } from 'react-i18next';
import { toIntlLocale } from '@/i18n/languages';
import { formatNumber } from '@/lib/format';
import { API } from '../../helpers';
import CardTable from '../../components/common/ui/CardTable';
import { formatBytes } from './s3Settings';
import useDeliveryReport from './useDeliveryReport';

const { Text, Title } = Typography;
const labels = {
  off: 'Off',
  queue: 'Queue only',
  pilot: 'Pilot package',
  automatic: 'Automatic delivery',
  configuration: 'Invalid SFTP configuration',
  pilot_sent: 'Pilot sent · awaiting approval',
  unconfirmed: 'Check receipt before retrying',
  publishing: 'Check receipt before retrying',
  review_failed: 'Return check failed',
  packing_failed: 'Packaging failed',
  upload_failed: 'SFTP transfer failed',
  idle: 'Idle',
  collecting: 'Collecting records',
  packing: 'Packing',
  uploading: 'Uploading',
  ready: 'Ready',
  sent: 'Uploaded',
  returned: 'Returned',
  corrected: 'Corrected and requeued',
  archived: 'Receipt retained',
  truncated: 'Truncated capture',
  status_time: 'Invalid status or time',
  protocol: 'Unsupported protocol',
  request: 'Invalid request',
  response: 'Invalid response',
  stream: 'Missing SSE events',
  request_id: 'Invalid response ID',
  inactive_model: 'Model outside delivery scope',
  rounds: 'Fewer than two user turns',
  agent: 'No matched tool call and result',
  bulk: 'Batch, probe or synthetic traffic',
  media: 'GPT requires text only',
  gpt_history: 'GPT request or history incomplete',
  encrypted: 'GPT encrypted content missing',
  signature: 'Claude signature missing',
  incomplete: 'Incomplete model reply',
  safety: 'Content safety check failed',
  privacy: 'Could not mask safely',
  usage: 'Incomplete token usage',
  model: 'Invalid model',
  duplicate: 'Duplicate ID',
  oversize: 'Single request over 100 MiB',
};

function SFTPConnection({
  current,
  editable,
  onSaved,
  canSwitch,
  enabled,
  refresh,
}) {
  const { t } = useTranslation();
  const id = React.useId();
  const [draft, setDraft] = React.useState(null);
  const [busy, setBusy] = React.useState(false);
  const [notice, setNotice] = React.useState('');
  const values = draft || { ...current, password: '' };
  const changed =
    values.host.trim() !== current.host ||
    values.username.trim() !== current.username;
  const stale = values.revision !== current.revision;
  const disabled = Boolean(busy) || !editable;
  const needsSave =
    !current.password_saved || changed || Boolean(values.password);
  const switchDisabled =
    disabled || !canSwitch || (!enabled && (needsSave || stale));
  const issue = {
    SFTP_LOGIN: t('Sign in again before saving SFTP settings.'),
    SFTP_POLICY: t('The server policy restricts the SFTP address or username.'),
    SFTP_STALE: t('Settings changed. Reload this page before saving.'),
    SFTP_INVALID: t('Check the server address, username and password.'),
    SFTP_CHANNELS: t(
      'Enable capture on at least one authorized channel first.',
    ),
  };
  const edit = (key, value) => {
    setNotice('');
    setDraft({ ...values, password: '', [key]: value });
  };
  const toggle = async (value) => {
    if (switchDisabled) return;
    setBusy('switch');
    setNotice('');
    try {
      const { data } = await API.put(
        '/api/conversation_logs/sftp/enabled',
        { enabled: value, revision: current.revision },
        { headers: { 'X-SFTP-Action': 'save' }, skipErrorHandler: true },
      );
      if (!data?.success || !data.data?.revision) throw new Error();
      setDraft((prev) =>
        prev && prev.revision === current.revision
          ? { ...prev, revision: data.data.revision, password: '' }
          : prev,
      );
      onSaved(data.data, value);
    } catch (error) {
      const code = error.response?.data?.code;
      setNotice(Object.hasOwn(issue, code) ? code : 'failed');
      refresh();
    } finally {
      setBusy(false);
    }
  };
  const save = async () => {
    if (disabled || stale || !draft) return;
    setBusy('save');
    setNotice('');
    try {
      const {
        host,
        username,
        password,
        revision,
        port,
        protocol,
        directory,
        provider_code,
      } = values;
      const { data } = await API.put(
        '/api/conversation_logs/sftp/connection',
        {
          host: host.trim(),
          username: username.trim(),
          password,
          revision,
          port,
          protocol,
          directory,
          provider_code,
        },
        { headers: { 'X-SFTP-Action': 'save' }, skipErrorHandler: true },
      );
      if (!data?.success || !data.data?.revision) throw new Error();
      setDraft(null);
      onSaved(data.data);
      setNotice('saved');
    } catch (error) {
      const code = error.response?.data?.code;
      setNotice(Object.hasOwn(issue, code) ? code : 'failed');
      setDraft((prev) => (prev ? { ...prev, password: '' } : null));
    } finally {
      setBusy(false);
    }
  };
  let warning = '';
  if (!editable) warning = t('Edit SFTP settings on the primary server.');
  else if (stale) warning = issue.SFTP_STALE;
  else if (notice && notice !== 'saved')
    warning = issue[notice] || t('Could not save SFTP settings.');
  const valid =
    values.host.trim() &&
    values.username.trim() &&
    values.password &&
    !/[\s/:@]/.test(values.host.trim()) &&
    /^[a-zA-Z0-9_][a-zA-Z0-9_.@-]{0,127}$/.test(values.username.trim());
  return (
    <Card className='!rounded-2xl min-w-0' bodyStyle={{ padding: 16 }}>
      <section aria-label={t('SFTP connection')} className='space-y-3'>
        <div className='space-y-1'>
          <div className='flex flex-wrap items-center gap-3'>
            <Switch
              aria-label={t('Enable SFTP delivery')}
              checked={enabled}
              loading={busy === 'switch'}
              disabled={switchDisabled}
              checkedText={t('开')}
              uncheckedText={t('关')}
              onChange={toggle}
            />
            <Text strong>{t('Enable SFTP delivery')}</Text>
          </div>
          <Text type='secondary'>
            {editable && !canSwitch
              ? t('Delivery is controlled by the server policy.')
              : !enabled && needsSave
                ? t('Save the connection before enabling delivery.')
                : t(
                    'Enable to authorize all current capture channels for automatic delivery. Turning it off keeps the queue.',
                  )}
          </Text>
        </div>
        {[
          ['host', t('Server address')],
          ['port', t('Port')],
          ['protocol', t('Protocol')],
          ['username', t('Username')],
          ['password', t('Password')],
          ['directory', t('Writable directory')],
          ['provider_code', t('Data archive code')],
        ].map(([key, title]) => {
          const field = id + '-' + key;
          const password = key === 'password';
          const fixed = !['host', 'username', 'password'].includes(key);
          return (
            <div
              key={key}
              className='grid min-w-0 gap-1 sm:grid-cols-[minmax(9rem,12rem)_minmax(0,1fr)] sm:items-center sm:gap-4'
            >
              {fixed ? (
                <>
                  <Text type='secondary'>{title}</Text>
                  <Text strong>{values[key]}</Text>
                </>
              ) : (
                <>
                  <label htmlFor={field}>{title}</label>
                  <Input
                    id={field}
                    disabled={disabled}
                    autoComplete={password ? 'new-password' : 'off'}
                    mode={password ? 'password' : undefined}
                    maxLength={password ? 4096 : 253}
                    placeholder={
                      password && current.password_saved && !changed
                        ? t('Saved. Enter a new password to replace it')
                        : ''
                    }
                    value={values[key]}
                    onChange={(v) => edit(key, v)}
                  />
                </>
              )}
            </div>
          );
        })}
        <div className='flex flex-wrap items-center gap-3'>
          <Button
            theme='solid'
            type='primary'
            loading={busy === 'save'}
            disabled={disabled || stale || !valid}
            onClick={save}
          >
            {t('Save SFTP settings')}
          </Button>
          {warning && (
            <Text role='alert' type='warning'>
              {warning}
            </Text>
          )}
          {!warning && notice === 'saved' && (
            <Text role='status' type='success'>
              {t('SFTP connection saved.')}
            </Text>
          )}
        </div>
      </section>
    </Card>
  );
}

export default function SFTPDelivery({ active }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const { stats, setStats, loading, failed, refresh } = useDeliveryReport(
    active,
    '/api/conversation_logs/sftp',
  );
  const value = (n) => formatNumber(n, locale);
  const bytes = (n) => formatBytes(n, { iec: true, locale });
  const pack = stats?.current_package;
  const today = stats?.today;
  const lastUpload = today?.last_sent_at
    ? new Intl.DateTimeFormat(locale, {
        dateStyle: 'short',
        timeStyle: 'medium',
        timeZone: 'Asia/Shanghai',
        hourCycle: 'h23',
      }).format(today.last_sent_at * 1000)
    : '—';
  const label = (k) => (labels[k] ? t(labels[k]) : '—');
  const problem = [
    'configuration',
    'unconfirmed',
    'review_failed',
    'packing_failed',
    'upload_failed',
  ].includes(stats?.state);
  const columns = [
    {
      title: t('Package'),
      dataIndex: 'id',
      render: (id, row) => (
        <div className='break-all'>
          {'batch_' + String(id).padStart(5, '0') + '.tar.gz'}
          {row.status === 'publishing' && row.digest && (
            <code className='block max-w-64 text-xs'>SHA256: {row.digest}</code>
          )}
        </div>
      ),
    },
    { title: t('Data date'), dataIndex: 'source_day' },
    {
      title: t('Directory'),
      dataIndex: 'directory',
      render: (day, row) => (
        <Text type={day !== row.source_day ? 'warning' : 'secondary'}>
          {'/upload/' + day + '/'}
        </Text>
      ),
    },
    { title: t('Records'), dataIndex: 'records', render: value },
    {
      title: t('Size'),
      dataIndex: 'size',
      render: bytes,
    },
    {
      title: t('Status'),
      dataIndex: 'status',
      render: (state) => (
        <Tag
          color={['returned', 'publishing'].includes(state) ? 'orange' : 'grey'}
        >
          {label(state)}
        </Tag>
      ),
    },
  ];
  return (
    <section aria-label={t('SFTP delivery')} className='mt-3 space-y-3'>
      <div className='flex flex-wrap items-center justify-between gap-2'>
        <div className='flex flex-wrap items-center gap-2'>
          <Title heading={5}>{t('SFTP delivery')}</Title>
          {stats && (
            <Tag color={stats.mode === 'off' ? 'grey' : 'blue'}>
              {label(stats.mode)}
            </Tag>
          )}
          {stats?.state && stats.mode !== stats.state && (
            <Text role='status' type={problem ? 'danger' : 'secondary'}>
              {label(stats.state)}
            </Text>
          )}
        </div>
        <Button
          icon={<IconRefresh />}
          aria-label={t('Refresh')}
          loading={loading}
          onClick={refresh}
        >
          {t('Refresh')}
        </Button>
      </div>
      {failed && (
        <Banner
          type='warning'
          closeIcon={null}
          description={t('Could not refresh delivery status')}
        />
      )}
      {stats && (
        <>
          {active && stats.connection && (
            <SFTPConnection
              current={stats.connection}
              editable={stats.can_edit}
              canSwitch={stats.can_switch}
              enabled={stats.mode !== 'off'}
              refresh={refresh}
              onSaved={(connection, enabled) => {
                setStats((prev) => ({
                  ...prev,
                  connection,
                  ...(typeof enabled === 'boolean'
                    ? { mode: enabled ? 'automatic' : 'off', state: '' }
                    : {}),
                }));
                refresh();
              }}
            />
          )}
          {stats.can_edit === false && !stats.connection && (
            <Banner
              type='warning'
              closeIcon={null}
              description={t('Could not load SFTP settings.')}
            />
          )}
          <Text type='secondary' className='block'>
            {t(
              'Daily deadline: 00:45 Beijing time · Uploaded does not mean accepted.',
            )}
          </Text>
          {stats.mode !== 'off' && (
            <Text type='secondary' className='block'>
              {t(
                'All models · At least two user turns and one matched tool result. Automatic masking is only a first pass.',
              )}
            </Text>
          )}
          {stats.mode === 'automatic' && pack?.target_bytes > 0 && (
            <Card className='!rounded-2xl' bodyStyle={{ padding: 16 }}>
              <div className='flex flex-wrap items-baseline justify-between gap-2'>
                <Text strong>{t('Current package')}</Text>
                <div className='flex flex-wrap items-baseline gap-3 tabular-nums'>
                  <Text type='secondary'>
                    {t('{{value}} records', { value: value(pack.records) })}
                  </Text>
                  <Text strong>
                    {bytes(pack.bytes)} / {bytes(pack.target_bytes)}
                  </Text>
                </div>
              </div>
              <div aria-hidden='true' className='my-2'>
                <Progress
                  percent={Math.min(
                    100,
                    (pack.bytes / pack.target_bytes) * 100,
                  )}
                  strokeWidth={6}
                  showInfo={false}
                />
              </div>
              <Text type='secondary' size='small'>
                {t(
                  'Upload at the target size or at 00:00 Beijing time. Maximum: 100 MiB per package.',
                )}
              </Text>
            </Card>
          )}
          <div className='grid grid-cols-2 gap-3 md:grid-cols-4'>
            {[
              [t('Authorized channels'), value(stats.channels)],
              [t('Queued records'), value(stats.pending)],
              [t('Held records'), value(stats.held)],
              [t('Returned packages'), value(stats.returned)],
              ...(today
                ? [
                    [t('Qualified today'), value(today.qualified)],
                    [t('Packages uploaded today'), value(today.packages)],
                    [t('Records uploaded today'), value(today.records)],
                    [t('Uploaded size today'), bytes(today.bytes)],
                  ]
                : []),
            ].map(([title, n]) => (
              <Card
                key={title}
                className='!rounded-2xl min-w-0'
                bodyStyle={{ padding: 16 }}
              >
                <Text type='secondary'>{title}</Text>
                <div className='text-2xl font-semibold tabular-nums'>{n}</div>
              </Card>
            ))}
          </div>
          {today && (
            <Text type='secondary' className='block tabular-nums'>
              {t('Last successful upload (UTC+8)')}: {lastUpload}
            </Text>
          )}
          {stats.returned > 0 && (
            <Banner
              type='warning'
              closeIcon={null}
              description={t(
                'Read the matching .reason.txt before correcting a return. Do not resend unchanged files.',
              )}
            />
          )}
          {stats.attention?.length > 0 && (
            <>
              <Title heading={6}>
                {t('Older packages requiring attention')}
              </Title>
              <CardTable
                columns={columns}
                dataSource={stats.attention}
                rowKey='id'
                size='small'
                hidePagination
              />
            </>
          )}
          <Title heading={6}>{t('Recent packages')}</Title>
          {stats.batches?.length ? (
            <CardTable
              columns={columns}
              dataSource={stats.batches}
              rowKey='id'
              size='small'
              hidePagination
            />
          ) : (
            <Text type='tertiary'>{t('No packages yet')}</Text>
          )}
          <Title heading={6}>{t('Preflight rejects · last 7 days')}</Title>
          {stats.rejects?.length ? (
            <CardTable
              columns={[
                { title: t('Date'), dataIndex: 'date' },
                { title: t('Reason'), dataIndex: 'reason', render: label },
                { title: t('Records'), dataIndex: 'rejected', render: value },
              ]}
              dataSource={stats.rejects}
              rowKey={(row) => row.date + row.reason}
              size='small'
              hidePagination
            />
          ) : (
            <Text type='tertiary'>{t('No preflight rejects')}</Text>
          )}
        </>
      )}
    </section>
  );
}
