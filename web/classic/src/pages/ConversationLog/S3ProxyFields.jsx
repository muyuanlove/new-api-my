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
import { Button, Input, Space, Typography } from '@douyinfe/semi-ui';
import { useTranslation } from 'react-i18next';
import { API } from '../../helpers';
import { formatBytes, proxyIssue, singleS3Target } from './s3Settings';

// Only map known, server-controlled outcomes. Never render an untrusted
// response or a thrown Axios object (both can contain sensitive data).
function speedFailure(message, t) {
  switch (message) {
    case 'S3 proxy CONNECT failed (HTTP 407)':
      return t(
        'The proxy rejected authentication. Check the proxy username and password.',
      );
    case 'S3 request through proxy failed':
      return t(
        'Proxy connection failed. Check the address, credentials and network.',
      );
    case 'S3 TLS verification failed while using proxy':
      return t(
        'TLS certificate verification failed. Check the proxy and S3 endpoint.',
      );
    case 'S3 upload test timed out':
    case 'S3 request through proxy timed out':
      return t('The upload test timed out. No speed was recorded.');
    case 'S3 did not confirm the test upload':
      return t('S3 did not confirm the test upload. No speed was recorded.');
    case 'An S3 upload speed test is already running. Try again later':
      return t('Upload speed tests are busy. Try again later.');
    case 'The saved S3 proxy credentials changed. Re-enter the proxy password':
    case 'Cannot access the S3 proxy encryption key. Check CRYPTO_SECRET or the persistent data directory':
      return t(message);
    default:
      return t(
        'S3 upload speed test failed. Check the endpoint, proxy and permissions.',
      );
  }
}

export default function S3ProxyFields(props) {
  const { t } = useTranslation();
  const id = useId();
  const proxy = props.target.proxy || {};
  const configured = Boolean(proxy.url?.trim());
  const issue = proxyIssue(props.target);
  const enabled = props.s3.enabled && props.target.enabled;
  const [results, setResults] = useState({});
  const [busy, setBusy] = useState('');
  const request = useRef(0);

  // The list can reuse a row after a deletion. A late response cannot
  // describe the new target, even if its bucket name happens to match.
  useEffect(() => {
    setResults({});
    setBusy('');
    return () => {
      request.current += 1;
    };
  }, [props.target, enabled]);

  const measure = async (route) => {
    const selected = singleS3Target(props.s3, props.target);
    if (!selected.enabled || busy || issue) return;
    if (route === 'direct') delete selected.proxy;
    const token = ++request.current;
    setBusy(route);
    setResults((prev) => ({ ...prev, [route]: null }));
    let result = { failed: true };
    try {
      const response = await API.post(
        '/api/conversation_logs/s3/speed_test',
        selected,
        {
          disableDuplicate: true,
          skipErrorHandler: true,
          timeout: 105000,
        },
      );
      const data = response.data.data;
      const expected =
        route === 'direct'
          ? 'direct'
          : new URL(proxy.url.trim()).protocol.slice(0, -1);
      if (!response.data.success) {
        result = {
          failed: true,
          reason: speedFailure(response.data.message, t),
        };
      } else if (
        data?.route === expected &&
        Number.isFinite(data.upload_bytes_per_second) &&
        data.upload_bytes_per_second > 0 &&
        Number.isFinite(data.elapsed_ms) &&
        data.elapsed_ms > 0
      ) {
        result = {
          rate: data.upload_bytes_per_second,
          ms: data.elapsed_ms,
          cleanupFailed: data.cleanup_failed === true,
        };
      }
    } catch {
      // Do not display a raw proxy error, server echo or Axios config.
    } finally {
      if (token === request.current) {
        setResults((prev) => ({ ...prev, [route]: result }));
        setBusy('');
      }
    }
  };

  const disabled =
    props.disabled || !enabled || Boolean(busy) || Boolean(issue);
  const errors = {
    address: t(
      'Use http://host:port, https://host:port or socks5://host:port without credentials or a path',
    ),
    credentials: t(
      'Enter both the S3 proxy username and password, or leave both empty',
    ),
    https: t('An S3 proxy requires an HTTPS storage endpoint'),
  };
  return (
    <section
      aria-label={t('S3 proxy and upload speed')}
      className='mt-3 space-y-2 rounded-md border p-3'
    >
      <div className='grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-3'>
        <div>
          <label htmlFor={id + '-url'}>{t('S3 proxy URL')}</label>
          <Input
            id={id + '-url'}
            autoComplete='off'
            value={proxy.url || ''}
            placeholder='http://host:8080 · socks5://host:1080'
            disabled={props.disabled}
            aria-invalid={issue === 'address'}
            onChange={(url) =>
              props.onChange({
                url,
                username: url.trim() ? proxy.username || '' : '',
              })
            }
          />
        </div>
        <div>
          <label htmlFor={id + '-user'}>{t('Proxy username')}</label>
          <Input
            id={id + '-user'}
            autoComplete='off'
            disabled={props.disabled || !configured}
            value={proxy.username || ''}
            onChange={(username) =>
              props.onChange({ url: proxy.url, username })
            }
          />
        </div>
        <div>
          <label htmlFor={id + '-password'}>{t('Proxy password')}</label>
          <Input
            id={id + '-password'}
            autoComplete='new-password'
            mode='password'
            disabled={props.disabled || !configured}
            placeholder={
              proxy.password_ref
                ? t('Saved. Enter a new password to replace it')
                : ''
            }
            value={proxy.password || ''}
            onChange={(password) =>
              props.onChange({
                url: proxy.url,
                username: proxy.username,
                password,
              })
            }
          />
        </div>
      </div>
      <Typography.Text className='block' type='secondary'>
        {t(
          'Leave empty for direct access. S3 uses HTTPS through the proxy. Use HTTP or SOCKS5 authentication only on trusted networks.',
        )}
      </Typography.Text>
      {issue && (
        <div role='alert'>
          <Typography.Text type='danger'>{errors[issue]}</Typography.Text>
        </div>
      )}
      <Space wrap>
        {configured && (
          <Button
            htmlType='button'
            disabled={disabled}
            loading={busy === 'proxy'}
            onClick={() => measure('proxy')}
          >
            {t('Test proxy speed')}
          </Button>
        )}
        <Button
          htmlType='button'
          disabled={disabled}
          loading={busy === 'direct'}
          onClick={() => measure('direct')}
        >
          {t('Test direct speed')}
        </Button>
        <Typography.Text type='tertiary'>
          {t(
            'Each test uploads 1 MiB of random data to this bucket and attempts to delete it. Settings are not saved.',
          )}
        </Typography.Text>
      </Space>
      {['proxy', 'direct'].map((route) => {
        const item = results[route];
        if (!item) return null;
        return (
          <div key={route} role='status'>
            <Typography.Text strong>
              {route === 'proxy' ? t('Proxy') : t('Direct')}:{' '}
            </Typography.Text>
            {item.failed ? (
              item.reason || speedFailure(null, t)
            ) : (
              <Typography.Text>
                {formatBytes(item.rate)}/s · {item.ms} ms
              </Typography.Text>
            )}
            {item.cleanupFailed && (
              <Typography.Text type='warning'>
                {' '}
                · {t('测试对象清理失败')}
              </Typography.Text>
            )}
          </div>
        );
      })}
    </section>
  );
}
