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

import React, { useEffect, useState } from 'react';
import {
  Button,
  Card,
  Input,
  Progress,
  Space,
  Spin,
  Table,
  Tag,
  Typography,
} from '@douyinfe/semi-ui';
import { IconCopy, IconRefresh } from '@douyinfe/semi-icons';
import { useTranslation } from 'react-i18next';
import {
  API,
  copy,
  showError,
  showSuccess,
  timestamp2string,
} from '../../helpers';

const { Text, Title } = Typography;

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let value = Number(bytes);
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx += 1;
  }
  return `${value.toFixed(value >= 100 || idx === 0 ? 0 : 2)} ${units[idx]}`;
}

function formatTimestamp(ts) {
  if (!ts || ts <= 0) return '-';
  return timestamp2string(ts);
}

function uploadStatusTag(status, t) {
  const map = {
    pending: { color: 'grey', text: t('排队中') },
    uploading: { color: 'blue', text: t('上传中') },
    succeeded: { color: 'green', text: t('成功') },
    failed: { color: 'red', text: t('失败') },
  };
  const cfg = map[status] || { color: 'grey', text: status || '-' };
  return <Tag color={cfg.color}>{cfg.text}</Tag>;
}

function TransferProgress({ transfer }) {
  const { t } = useTranslation();
  if (!transfer) return '—';

  const { confirmed, total, sent, phase, part, parts, attempt } = transfer;
  let phaseLabel = phase;
  const multipartControl = phase === 'initiating' || phase === 'completing';
  if (phase === 'initiating') phaseLabel = t('Initiating multipart upload');
  if (phase === 'completing')
    phaseLabel = t(
      'All parts confirmed; waiting for S3 to complete the object',
    );
  if (phase === 'sending') phaseLabel = t('Sending request body');
  if (phase === 'waiting_response') phaseLabel = t('Waiting for S3 response');
  if (phase === 'retrying') phaseLabel = t('Waiting to retry');
  const confirmedLabel = t('S3 confirmed: {{confirmed}} / {{total}}', {
    confirmed: formatBytes(confirmed),
    total: formatBytes(total),
  });

  return (
    <div className='flex flex-col gap-1 tabular-nums'>
      <div>{confirmedLabel}</div>
      {total > 0 && (
        <Progress
          aria-label={t('S3 confirmed progress')}
          aria-valuetext={confirmedLabel}
          percent={Math.min(100, Math.floor((confirmed / total) * 100))}
          showInfo={false}
        />
      )}
      {!multipartControl && (
        <div>
          {t('Current part passed to HTTP (not S3 confirmation): {{bytes}}', {
            bytes: formatBytes(sent),
          })}
        </div>
      )}
      <div className='flex flex-wrap gap-x-3'>
        {phaseLabel && <span>{phaseLabel}</span>}
        {!multipartControl && part > 0 && parts > 0 && (
          <span>{t('Part {{part}}/{{parts}}', { part, parts })}</span>
        )}
        {!multipartControl && attempt > 0 && (
          <span>
            {t('Attempt {{attempt}} · retries {{retries}}', {
              attempt,
              retries: attempt - 1,
            })}
          </span>
        )}
      </div>
    </div>
  );
}

const S3UploadLogs = ({ active = true }) => {
  const { t } = useTranslation();
  const [loading, setLoading] = useState(false);
  const [logs, setLogs] = useState([]);
  const [jobID, setJobID] = useState('');
  const [query, setQuery] = useState({ page: 1, pageSize: 50, jobID: '' });
  const { page, pageSize } = query;
  const [total, setTotal] = useState(0);

  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    let pending = false;
    const load = async (background) => {
      if (pending || document.hidden) return;
      pending = true;
      if (!background) setLoading(true);
      try {
        const params = { p: query.page, page_size: query.pageSize };
        if (query.jobID) params.job_id = query.jobID;
        const res = await API.get('/api/conversation_logs/s3_uploads', {
          params,
          disableDuplicate: true,
          skipErrorHandler: true,
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        const { success, message, data } = res.data;
        if (!success) {
          if (!background) showError(message);
          return;
        }
        setLogs((data?.items || []).map((item) => ({ ...item, key: item.id })));
        setTotal(data?.total || 0);
      } catch (e) {
        if (!background && !controller.signal.aborted)
          showError(e.message || t('加载 S3 上传记录失败'));
      } finally {
        pending = false;
        if (!background && !controller.signal.aborted) setLoading(false);
      }
    };
    setLoading(false);
    load(false);
    const poll = () => load(true);
    const timer = window.setInterval(poll, 10000);
    document.addEventListener('visibilitychange', poll);
    return () => {
      controller.abort();
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', poll);
    };
  }, [active, query, t]);

  const applyFilter = () =>
    setQuery({ page: 1, pageSize, jobID: jobID.trim() });

  const copyObjectKey = async (value) => {
    if (!value) return;
    await copy(value);
    showSuccess(t('已复制'));
  };

  const columns = [
    {
      title: 'Job',
      dataIndex: 'job_id',
      width: 150,
      render: (v) => (
        <Text
          ellipsis={{ showTooltip: true }}
          style={{ width: 130, fontFamily: 'monospace' }}
        >
          {v || '-'}
        </Text>
      ),
    },
    {
      title: t('状态'),
      dataIndex: 'status',
      width: 100,
      render: (v) => uploadStatusTag(v, t),
    },
    {
      title: t('文件'),
      dataIndex: 'file_name',
      width: 210,
      render: (v) => (
        <Text ellipsis={{ showTooltip: true }} style={{ width: 190 }}>
          {v || '-'}
        </Text>
      ),
    },
    {
      title: t('大小'),
      dataIndex: 'file_size',
      width: 110,
      align: 'right',
      render: (v) => formatBytes(v),
    },
    {
      title: t('Transfer progress'),
      dataIndex: 'transfer',
      width: 320,
      render: (transfer) => <TransferProgress transfer={transfer} />,
    },
    {
      title: t('Upload speed (current attempt)'),
      width: 170,
      render: (_, { status, transfer }) => {
        const rate = transfer?.upload_bytes_per_second;
        return status === 'uploading' &&
          transfer?.phase === 'sending' &&
          Number.isFinite(rate) &&
          rate >= 0
          ? `${formatBytes(rate)}/s`
          : '—';
      },
    },
    {
      title: t('Last heartbeat'),
      width: 165,
      render: (_, record) => formatTimestamp(record.transfer?.heartbeat),
    },
    {
      title: t('Last progress'),
      width: 165,
      render: (_, record) => formatTimestamp(record.transfer?.last_progress),
    },
    {
      title: t('S3 Bucket'),
      dataIndex: 'bucket',
      width: 150,
      render: (v) => (
        <Text ellipsis={{ showTooltip: true }} style={{ width: 130 }}>
          {v || '-'}
        </Text>
      ),
    },
    {
      title: t('S3 Endpoint'),
      dataIndex: 'endpoint',
      width: 220,
      render: (v) => (
        <Text ellipsis={{ showTooltip: true }} style={{ width: 200 }}>
          {v || '-'}
        </Text>
      ),
    },
    {
      title: t('对象 Key'),
      dataIndex: 'object_key',
      width: 360,
      render: (v) => (
        <Space spacing={4}>
          <Text ellipsis={{ showTooltip: true }} style={{ width: 300 }}>
            {v || '-'}
          </Text>
          {v && (
            <Button
              size='small'
              icon={<IconCopy />}
              onClick={() => copyObjectKey(v)}
            />
          )}
        </Space>
      ),
    },
    {
      title: 'ETag',
      dataIndex: 'etag',
      width: 160,
      render: (v) => (
        <Text ellipsis={{ showTooltip: true }} style={{ width: 140 }}>
          {v || '-'}
        </Text>
      ),
    },
    {
      title: t('开始时间'),
      dataIndex: 'started_at',
      width: 160,
      render: formatTimestamp,
    },
    {
      title: t('完成时间'),
      dataIndex: 'finished_at',
      width: 160,
      render: formatTimestamp,
    },
    {
      title: t('错误'),
      dataIndex: 'error_message',
      width: 260,
      render: (v) => (
        <Text
          type={v ? 'danger' : 'tertiary'}
          ellipsis={{ showTooltip: true }}
          style={{ width: 240 }}
        >
          {v || '-'}
        </Text>
      ),
    },
  ];

  return (
    <div className='flex flex-col gap-3'>
      <Card className='!rounded-2xl' bordered>
        <div className='flex flex-col md:flex-row md:items-center md:justify-between gap-3'>
          <Title heading={5} style={{ margin: 0 }}>
            {t('S3 上传记录')}
          </Title>
          <Space wrap>
            <Input
              value={jobID}
              onChange={setJobID}
              onEnterPress={applyFilter}
              placeholder='Job ID'
              style={{ width: 220 }}
            />
            <Button onClick={applyFilter}>{t('筛选')}</Button>
            <Button
              icon={<IconRefresh />}
              onClick={() => setQuery({ ...query })}
              loading={loading}
            >
              {t('刷新')}
            </Button>
          </Space>
        </div>
      </Card>

      <Card className='!rounded-2xl' bordered>
        <Spin spinning={loading}>
          <Table
            columns={columns}
            dataSource={logs}
            pagination={{
              currentPage: page,
              pageSize,
              total,
              pageSizeOpts: [20, 50, 100],
              showSizeChanger: true,
              onPageChange: (nextPage) =>
                setQuery({ ...query, page: nextPage }),
              onPageSizeChange: (nextPageSize) =>
                setQuery({ ...query, page: 1, pageSize: nextPageSize }),
            }}
            scroll={{ x: 2860 }}
            empty={t('暂无 S3 上传记录')}
          />
        </Spin>
      </Card>
    </div>
  );
};

export default S3UploadLogs;
