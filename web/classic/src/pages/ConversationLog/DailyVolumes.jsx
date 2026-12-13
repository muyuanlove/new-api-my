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

import React, { useState } from 'react';
import { Button, Card, Progress, Tag, Typography } from '@douyinfe/semi-ui';
import { useTranslation } from 'react-i18next';
import { toIntlLocale } from '@/i18n/languages';
import { formatNumber } from '@/lib/format';
import CardTable from '../../components/common/ui/CardTable';
import { formatBytes } from './s3Settings';

const { Text, Title } = Typography;

export default function DailyVolumes({ stats }) {
  const { t, i18n } = useTranslation();
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language);
  const volumeSize = (value) => formatBytes(value, { iec: true, locale });
  const [showBuckets, setShowBuckets] = useState(false);
  const rows = stats.days;
  const today = rows[0];
  const partial = rows.some((row) => row.capture_coverage !== 'tracked');
  const metrics = [
    {
      field: 'captured_bytes',
      count: 'captured_records',
      label: t('Raw capture'),
      color: 'var(--semi-color-primary)',
    },
    {
      field: 'backup_bytes',
      count: 'backup_records',
      label: t('Compressed uploads'),
      color: 'var(--semi-color-success)',
    },
    {
      field: 'bucket_bytes',
      count: 'bucket_objects',
      label: t('Bucket writes'),
      color: 'var(--semi-color-warning)',
    },
  ].map((metric) => ({
    ...metric,
    total: rows.reduce((sum, row) => sum + row[metric.field], 0),
    peak: Math.max(...rows.map((row) => row[metric.field])),
  }));

  const amount = (row, metric, headline = false) => {
    const capture = metric.field === 'captured_bytes';
    if (capture && row.capture_coverage === 'unavailable') {
      return <Text type='tertiary'>—</Text>;
    }
    const value = formatNumber(row[metric.count], locale);
    const size = row[metric.field];
    return (
      <div className='flex flex-wrap items-baseline gap-x-2 gap-y-1'>
        <span
          className={
            headline
              ? 'text-2xl font-semibold'
              : 'whitespace-nowrap font-medium'
          }
          title={formatNumber(size, locale) + ' B'}
        >
          {volumeSize(size)}
        </span>
        <Text type='secondary' size='small'>
          {metric.field === 'bucket_bytes'
            ? t('{{value}} files', { value })
            : t('{{value}} records', { value })}
        </Text>
        {capture && row.capture_coverage === 'partial' && (
          <Tag color='orange' size='small'>
            {t('Partial day')}
          </Tag>
        )}
      </div>
    );
  };

  const columns = [
    {
      title: t('Date'),
      dataIndex: 'date',
      width: '18%',
      render: (date) => <Text strong={date === today.date}>{date}</Text>,
    },
    ...metrics.map((metric) => ({
      title: metric.label,
      dataIndex: metric.field,
      render: (value, row) => (
        <div className='flex w-full min-w-0 flex-col gap-1.5'>
          {amount(row, metric)}
          {metric.peak > 0 && value > 0 && (
            <div aria-hidden='true'>
              <Progress
                percent={(value / metric.peak) * 100}
                stroke={metric.color}
                strokeWidth={4}
                showInfo={false}
              />
            </div>
          )}
          {showBuckets &&
            metric.field === 'bucket_bytes' &&
            row.buckets.map((bucket) => (
              <div
                key={bucket.bucket}
                className='flex flex-wrap items-baseline justify-between gap-x-2 text-xs'
              >
                <span className='break-all' title={bucket.bucket}>
                  {bucket.bucket}
                </span>
                <span className='whitespace-nowrap'>
                  {volumeSize(bucket.bytes)}
                </span>
              </div>
            ))}
        </div>
      ),
    })),
  ];

  return (
    <div className='space-y-3 tabular-nums'>
      <div className='grid grid-cols-1 gap-3 md:grid-cols-3'>
        {metrics.map((metric) => (
          <Card
            className='!rounded-2xl min-w-0'
            key={metric.field}
            bodyStyle={{ padding: 16 }}
          >
            <div className='flex flex-col gap-2'>
              <div className='flex items-center gap-2'>
                <span
                  aria-hidden='true'
                  className='h-2 w-2 rounded-full'
                  style={{ backgroundColor: metric.color }}
                />
                <Text strong>{metric.label}</Text>
              </div>
              {amount(today, metric, true)}
              <Text type='secondary' size='small'>
                {partial && metric.field === 'captured_bytes'
                  ? t('Tracked total: {{size}}', {
                      size: volumeSize(metric.total),
                    })
                  : t('{{days}}-day total: {{size}}', {
                      days: rows.length,
                      size: volumeSize(metric.total),
                    })}
              </Text>
            </div>
          </Card>
        ))}
      </div>
      <div className='space-y-1'>
        <Text type='secondary' size='small' className='block'>
          {t(
            'Count each completed backup once. Each bucket counts its own successful writes. Late uploads count on the day they finish.',
          )}
        </Text>
        {partial && (
          <Text type='secondary' size='small' className='block'>
            {t(
              'Capture tracking started at {{time}} (UTC+8). A dash means no tracking, not zero.',
              { time: stats.capture_since },
            )}
          </Text>
        )}
      </div>
      <div className='flex flex-wrap items-center justify-between gap-2'>
        <div className='flex flex-wrap items-baseline gap-x-3 gap-y-1'>
          <Title heading={6}>{t('Daily breakdown')}</Title>
          <Text type='secondary' size='small'>
            {t('Bars compare days within each column, not upload progress.')}
          </Text>
        </div>
        <Button
          size='small'
          aria-pressed={showBuckets}
          theme={showBuckets ? 'solid' : 'light'}
          onClick={() => setShowBuckets((shown) => !shown)}
        >
          {t('Show by bucket')}
        </Button>
      </div>
      <CardTable
        rowKey='date'
        tableLayout='fixed'
        columns={columns}
        dataSource={rows}
        hidePagination
        size='small'
        className='overflow-hidden rounded-xl'
      />
    </div>
  );
}
