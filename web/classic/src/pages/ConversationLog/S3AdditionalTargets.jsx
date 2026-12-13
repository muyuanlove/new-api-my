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

import React, { useEffect, useId, useRef, useState } from 'react';
import {
  Button,
  Card,
  Input,
  InputNumber,
  Popconfirm,
  Space,
  Switch,
  Typography,
} from '@douyinfe/semi-ui';
import { useTranslation } from 'react-i18next';
import { API } from '../../helpers';
import { proxyIssue, singleS3Target } from './s3Settings';
import S3ProxyFields from './S3ProxyFields';

const MAX_ADDITIONAL_TARGETS = 7;

function S3Target(props) {
  const { t } = useTranslation();
  const id = useId();
  const [testing, setTesting] = useState(null);
  const [result, setResult] = useState(null);
  const latest = useRef();
  const request = useRef(0);
  latest.current = props;
  useEffect(
    () => () => {
      request.current += 1;
    },
    [],
  );

  const testConnection = async () => {
    const target = props.target;
    const s3 = singleS3Target(props.s3, target);
    if (!s3.enabled) return;
    const token = ++request.current;
    setTesting(target);
    setResult(null);
    // Row removal/reordering or editing while testing must not apply a stale
    // response to a different target. Never display server echoes of credentials.
    const isCurrent = () =>
      token === request.current &&
      latest.current.target === target &&
      latest.current.s3.enabled;
    try {
      const response = await API.post('/api/conversation_logs/s3/test', s3);
      if (!isCurrent()) return;
      let message = t('S3 连接测试失败');
      if (response.data.success) {
        message = response.data.data?.cleanup_error
          ? t('测试对象清理失败')
          : t('S3 连接测试成功');
      }
      setResult({ target, message });
    } catch {
      if (isCurrent()) setResult({ target, message: t('S3 连接测试失败') });
    } finally {
      if (token === request.current) setTesting(null);
    }
  };

  const fields = [
    ['name', t('Target name')],
    ['endpoint', t('S3 Endpoint')],
    ['region', t('S3 Region')],
    ['bucket', t('S3 Bucket')],
    ['prefix', t('S3 对象前缀')],
    ['access_key', t('S3 Access Key')],
    ['secret_key', t('S3 Secret Key')],
  ];
  return (
    <Card
      title={t('Additional S3 target {{number}}', { number: props.index + 1 })}
    >
      <Space wrap className='mb-3'>
        <Switch
          aria-label={t('Enable target')}
          checked={Boolean(props.target.enabled)}
          disabled={props.disabled}
          onChange={(value) => props.onUpdate('enabled', value)}
        />
        <Typography.Text>{t('Enable target')}</Typography.Text>
        <Button
          htmlType='button'
          loading={testing === props.target}
          disabled={
            props.disabled ||
            !props.s3.enabled ||
            !props.target.enabled ||
            Boolean(proxyIssue(props.target))
          }
          onClick={testConnection}
        >
          {t('测试连接')}
        </Button>
        <Popconfirm
          title={t('Remove this additional S3 target?')}
          content={t(
            'Existing remote objects will not be deleted. Save settings to apply.',
          )}
          okText={t('确认')}
          cancelText={t('取消')}
          disabled={props.disabled}
          onConfirm={props.onRemove}
        >
          <span>
            <Button htmlType='button' type='danger' disabled={props.disabled}>
              {t('删除')}
            </Button>
          </span>
        </Popconfirm>
      </Space>
      <div className='grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-3'>
        {fields.map(([field, label]) => (
          <div key={field}>
            <label htmlFor={`${id}-${field}`}>{label}</label>
            <Input
              id={`${id}-${field}`}
              value={props.target[field] || ''}
              mode={
                field === 'access_key' || field === 'secret_key'
                  ? 'password'
                  : undefined
              }
              autoComplete={field === 'secret_key' ? 'new-password' : 'off'}
              disabled={props.disabled}
              onChange={(value) => props.onUpdate(field, value)}
            />
          </div>
        ))}
        <div>
          <Typography.Text>{t('启用目录轮换')}</Typography.Text>
          <Switch
            aria-label={t('启用目录轮换')}
            checked={Boolean(props.target.rotation_enabled)}
            disabled={props.disabled}
            onChange={(value) => props.onUpdate('rotation_enabled', value)}
          />
        </div>
        <div>
          <label htmlFor={`${id}-rotation-max`}>
            {t('每个目录最多分片数')}
          </label>
          <InputNumber
            id={`${id}-rotation-max`}
            value={props.target.rotation_max_objects}
            min={1}
            max={100000}
            precision={0}
            disabled={props.disabled || !props.target.rotation_enabled}
            onChange={(value) => props.onUpdate('rotation_max_objects', value)}
          />
        </div>
      </div>
      <S3ProxyFields
        s3={props.s3}
        target={props.target}
        disabled={props.disabled}
        onChange={(proxy) => props.onUpdate('proxy', proxy)}
      />
      {result?.target === props.target && props.s3.enabled && (
        <div role='status' className='mt-3'>
          {result.message}
        </div>
      )}
    </Card>
  );
}

export default function S3AdditionalTargets(props) {
  const { t } = useTranslation();
  const targets = props.s3.additional_targets || [];
  return (
    <section aria-label={t('Additional S3 targets')} className='mt-4 space-y-3'>
      <Typography.Title heading={5}>
        {t('Additional S3 targets')}
      </Typography.Title>
      <Typography.Paragraph>
        {t(
          'Configure up to 7 additional targets (8 total). Running jobs on this instance use the new concurrency limit within about 1 second of saving. Lowering it does not cancel uploads in progress. Targets, credentials and cleanup settings stay fixed for each job.',
        )}
      </Typography.Paragraph>
      <Typography.Paragraph>
        {t('Turning off S3 upload disables all targets.')}{' '}
        {t(
          'Local files are deleted only after every enabled target succeeds. Any target failure fails the upload and keeps local files.',
        )}
      </Typography.Paragraph>
      {targets.map((target, index) => (
        <S3Target
          key={index}
          index={index}
          target={target}
          s3={props.s3}
          disabled={props.disabled}
          onUpdate={(field, value) =>
            props.onChange(
              targets.map((item, i) =>
                i === index ? { ...item, [field]: value } : item,
              ),
            )
          }
          onRemove={() => props.onChange(targets.filter((_, i) => i !== index))}
        />
      ))}
      <Button
        htmlType='button'
        disabled={props.disabled || targets.length >= MAX_ADDITIONAL_TARGETS}
        onClick={() =>
          props.onChange([
            ...targets,
            {
              name: '',
              enabled: false,
              endpoint: '',
              region: '',
              bucket: '',
              access_key: '',
              secret_key: '',
              prefix: '',
              rotation_enabled: false,
              rotation_max_objects: 200,
            },
          ])
        }
      >
        {t('Add S3 target')}
      </Button>
    </section>
  );
}
