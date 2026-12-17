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
import { Banner, Button, Card, Tag, Typography } from '@douyinfe/semi-ui';
import { IconRefresh } from '@douyinfe/semi-icons';
import { useTranslation } from 'react-i18next';
import { toIntlLocale } from '@/i18n/languages';
import { formatNumber } from '@/lib/format';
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

export default function SFTPDelivery({ active }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const { stats, loading, failed, refresh } = useDeliveryReport(
    active,
    '/api/conversation_logs/sftp',
  );
  const value = (n) => formatNumber(n, locale);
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
      render: (size) => formatBytes(size, { iec: true, locale }),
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
          <Text type='secondary' className='block'>
            {t(
              'Daily deadline: 00:45 Beijing time · Uploaded does not mean accepted.',
            )}
          </Text>
          {stats.mode !== 'off' && (
            <Text type='secondary' className='block'>
              {t(
                'GPT, Claude and Gemini · At least two user turns and one matched tool result. Automatic masking is only a first pass.',
              )}
            </Text>
          )}
          {stats.mode === 'off' && (
            <Banner
              type='info'
              closeIcon={null}
              description={t(
                'Configure CONVERSATION_SFTP_CONFIG on the server to enable delivery.',
              )}
            />
          )}
          <div className='grid grid-cols-2 gap-3 md:grid-cols-4'>
            {[
              [t('Authorized channels'), stats.channels],
              [t('Queued records'), stats.pending],
              [t('Held records'), stats.held],
              [t('Returned packages'), stats.returned],
            ].map(([title, n]) => (
              <Card
                key={title}
                className='!rounded-2xl min-w-0'
                bodyStyle={{ padding: 16 }}
              >
                <Text type='secondary'>{title}</Text>
                <div className='text-2xl font-semibold tabular-nums'>
                  {value(n)}
                </div>
              </Card>
            ))}
          </div>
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
