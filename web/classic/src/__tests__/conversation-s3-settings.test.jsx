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
import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react';
import { afterAll, afterEach, beforeAll, expect, test, vi } from 'vitest';
import i18next from 'i18next';
import { initReactI18next } from 'react-i18next';
import { Toast } from '@douyinfe/semi-ui';
import { api } from '@/lib/http-client';
import S3AdditionalTargets from '../pages/ConversationLog/S3AdditionalTargets';
import ConversationLog from '../pages/ConversationLog';
import {
  mergeS3FormValues,
  singleS3Target,
} from '../pages/ConversationLog/s3Settings';

// Semi's illustration player probes canvas at module import; jsdom has none.
const originalCanvasContext = vi.hoisted(() => {
  const original = HTMLCanvasElement.prototype.getContext;
  HTMLCanvasElement.prototype.getContext = () => ({
    fillRect() {},
    clearRect() {},
    getImageData: () => ({ data: [] }),
  });
  return original;
});
afterAll(() => {
  HTMLCanvasElement.prototype.getContext = originalCanvasContext;
});

// Resolve the real ESM builds so Vitest dedupes React across the React 18
// companion and React 19 host. No UI behavior is mocked.
vi.mock(
  '@douyinfe/semi-ui',
  async () => import('../../node_modules/@douyinfe/semi-ui/lib/es/index.js'),
);
vi.mock(
  '@douyinfe/semi-icons',
  async () => import('../../node_modules/@douyinfe/semi-icons/lib/es/index.js'),
);
vi.mock(
  '@douyinfe/semi-illustrations',
  async () =>
    import('../../node_modules/@douyinfe/semi-illustrations/lib/es/index.js'),
);
vi.mock(
  '@douyinfe/semi-animation-react',
  async () =>
    import('../../node_modules/@douyinfe/semi-animation-react/lib/es/index.js'),
);
vi.mock(
  'react-i18next',
  async () => import('../../node_modules/react-i18next/dist/es/index.js'),
);

beforeAll(async () => {
  await i18next
    .use(initReactI18next)
    .init({ lng: 'en', resources: { en: { translation: {} } } });
});
// Adapt React 18's imperative DOM API to the host test renderer. Toasts still
// render their real component; this is only a renderer-version bridge.
vi.mock('react-dom', async (importOriginal) => {
  const actual = await importOriginal();
  const { createRoot } = await import('react-dom/client');
  const roots = new WeakMap();
  const bridge = {
    ...actual,
    render(element, container, callback) {
      const root = roots.get(container) || createRoot(container);
      roots.set(container, root);
      actual.flushSync(() => root.render(element));
      callback?.();
    },
    unmountComponentAtNode(container) {
      roots.get(container)?.unmount();
      roots.delete(container);
    },
  };
  return { ...bridge, default: bridge };
});
const originalAdapter = api.defaults.adapter;
afterEach(() => {
  act(() => Toast.destroyAll());
  api.defaults.adapter = originalAdapter;
});

function fixture() {
  return {
    enabled: true,
    endpoint: 'https://primary.invalid',
    region: 'us-east-1',
    bucket: 'primary',
    access_key: 'fake-primary-access',
    secret_key: 'fake-primary-secret',
    prefix: 'main',
    rotation_enabled: false,
    rotation_max_objects: 200,
    upload_concurrency: 3,
    delete_local_after_upload: true,
    additional_targets: [
      {
        name: 'Backup',
        enabled: true,
        endpoint: 'https://backup.invalid',
        region: 'us-west-1',
        bucket: 'backup',
        access_key: 'fake-backup-access',
        secret_key: 'fake-backup-secret',
        prefix: 'archive',
        rotation_enabled: false,
        rotation_max_objects: 50,
      },
    ],
  };
}

function Editor(props) {
  const [s3, setS3] = useState(props.s3);
  return (
    <S3AdditionalTargets
      s3={s3}
      onChange={(targets) => {
        const next = { ...s3, additional_targets: targets };
        setS3(next);
        props.onChange?.(next);
      }}
    />
  );
}

function response(config, data) {
  return { data, status: 200, statusText: 'OK', headers: {}, config };
}

test('adding an empty disabled target preserves the primary and requires confirmation to remove', async () => {
  const s3 = fixture();
  s3.additional_targets = [];
  const changed = vi.fn();
  render(<Editor s3={s3} onChange={changed} />);
  fireEvent.click(screen.getByRole('button', { name: 'Add S3 target' }));
  expect(
    screen.getByRole('switch', { name: 'Enable target' }),
  ).not.toBeChecked();
  expect(screen.getByRole('button', { name: '测试连接' })).toBeDisabled();
  expect(screen.getByLabelText('S3 Bucket')).toHaveValue('');
  expect(changed.mock.lastCall[0]).toMatchObject({
    ...s3,
    additional_targets: [
      {
        name: '',
        enabled: false,
        bucket: '',
        endpoint: '',
        access_key: '',
        secret_key: '',
      },
    ],
  });
  fireEvent.click(screen.getByRole('button', { name: '删除' }));
  expect(screen.getByLabelText('S3 Bucket')).toBeInTheDocument();
  fireEvent.click(await screen.findByRole('button', { name: '确认' }));
  await waitFor(() =>
    expect(screen.queryByLabelText('S3 Bucket')).not.toBeInTheDocument(),
  );
  expect(changed.mock.lastCall[0]).toEqual(s3);
});

test('seven additional targets disable adding an eighth', () => {
  const s3 = fixture();
  s3.additional_targets = Array.from({ length: 7 }, () => ({
    ...s3.additional_targets[0],
  }));
  render(<Editor s3={s3} />);
  expect(screen.getByRole('button', { name: 'Add S3 target' })).toBeDisabled();
});

test('global off prevents testing even when the target is enabled', () => {
  const s3 = { ...fixture(), enabled: false };
  render(<Editor s3={s3} />);
  expect(screen.getByRole('switch', { name: 'Enable target' })).toBeChecked();
  expect(screen.getByRole('button', { name: '测试连接' })).toBeDisabled();
  expect(singleS3Target(s3, s3.additional_targets[0]).enabled).toBe(false);
});

test('testing sends only the selected target with global settings and masks both credentials', async () => {
  const s3 = fixture();
  const requests = [];
  api.defaults.adapter = async (config) => {
    requests.push(JSON.parse(config.data));
    return response(config, { success: true });
  };
  render(<Editor s3={s3} />);
  expect(screen.getByLabelText('S3 Access Key')).toHaveAttribute(
    'type',
    'password',
  );
  expect(screen.getByLabelText('S3 Secret Key')).toHaveAttribute(
    'type',
    'password',
  );
  fireEvent.click(screen.getByRole('button', { name: '测试连接' }));
  expect(await screen.findByRole('status')).toHaveTextContent(
    'S3 连接测试成功',
  );
  expect(requests).toEqual([
    {
      enabled: true,
      endpoint: 'https://backup.invalid',
      region: 'us-west-1',
      bucket: 'backup',
      access_key: 'fake-backup-access',
      secret_key: 'fake-backup-secret',
      prefix: 'archive',
      rotation_enabled: false,
      rotation_max_objects: 50,
      upload_concurrency: 3,
      delete_local_after_upload: true,
    },
  ]);
  expect(document.body.textContent).not.toContain('fake-backup-secret');
  fireEvent.click(screen.getByRole('switch', { name: 'Enable target' }));
  expect(screen.getByRole('button', { name: '测试连接' })).toBeDisabled();
});

test('a failed connection never displays echoed credentials from the server', async () => {
  api.defaults.adapter = async (config) =>
    response(config, {
      success: false,
      message: 'fake-backup-secret',
    });
  render(<Editor s3={fixture()} />);
  fireEvent.click(screen.getByRole('button', { name: '测试连接' }));
  expect(await screen.findByRole('status')).toHaveTextContent(
    'S3 连接测试失败',
  );
  expect(document.body.textContent).not.toContain('fake-backup-secret');
});

test('a late test response cannot label another target after deleting its row', async () => {
  let finish;
  api.defaults.adapter = (config) =>
    new Promise((resolve) => {
      finish = () => resolve(response(config, { success: true }));
    });
  const s3 = fixture();
  s3.additional_targets.push({
    ...s3.additional_targets[0],
    name: 'Other',
    bucket: 'other',
  });
  render(<Editor s3={s3} />);
  fireEvent.click(screen.getAllByRole('button', { name: /测试连接/ })[0]);
  await waitFor(() => expect(finish).toBeTypeOf('function'));
  fireEvent.click(screen.getAllByRole('button', { name: '删除' })[0]);
  fireEvent.click(await screen.findByRole('button', { name: '确认' }));
  await waitFor(() =>
    expect(screen.getByLabelText('S3 Bucket')).toHaveValue('other'),
  );
  await act(async () => {
    finish();
  });
  expect(screen.queryByRole('status')).not.toBeInTheDocument();
});

test('merging stale form values preserves additions and removals and flattens primary tests', () => {
  const s3 = fixture();
  const merged = mergeS3FormValues(s3, {
    bucket: 'edited-primary',
    additional_targets: [],
  });
  expect(merged.bucket).toBe('edited-primary');
  expect(merged.additional_targets).toEqual(s3.additional_targets);
  expect(
    mergeS3FormValues({ ...s3, additional_targets: [] }, s3).additional_targets,
  ).toEqual([]);
  const primary = singleS3Target(merged);
  expect(primary.bucket).toBe('edited-primary');
  expect(primary).not.toHaveProperty('additional_targets');
  expect(JSON.stringify(primary)).not.toContain('fake-backup-secret');
});

test('the actual settings form saves and reloads added targets without losing primary values', async () => {
  let stored = { s3: fixture() };
  const writes = [];
  const tests = [];
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') {
      stored = JSON.parse(config.data);
      writes.push(stored);
      return response(config, { success: true, data: stored });
    }
    if (config.url.endsWith('/s3/test')) {
      tests.push(JSON.parse(config.data));
      return response(config, { success: true });
    }
    if (config.url.endsWith('/summary')) {
      return response(config, {
        success: true,
        data: { settings: stored, summary: {} },
      });
    }
    if (config.url === '/api/conversation_logs') {
      return response(config, { success: true, data: { items: [], total: 0 } });
    }
    return response(config, { success: true, data: null });
  };
  render(<ConversationLog />);
  fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
  const region = await screen.findByRole('region', {
    name: 'Additional S3 targets',
  });
  await waitFor(() =>
    expect(within(region).getByLabelText('S3 Bucket')).toHaveValue('backup'),
  );
  fireEvent.click(screen.getAllByRole('button', { name: /测试连接/ })[0]);
  await waitFor(() => expect(tests).toHaveLength(1));
  expect(tests[0].bucket).toBe('primary');
  expect(tests[0]).not.toHaveProperty('additional_targets');
  fireEvent.click(
    within(region).getByRole('button', { name: 'Add S3 target' }),
  );
  fireEvent.change(within(region).getAllByLabelText('S3 Bucket')[1], {
    target: { value: 'new-disabled' },
  });
  fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
  await waitFor(() => expect(writes).toHaveLength(1));
  expect(writes[0].s3.bucket).toBe('primary');
  expect(writes[0].s3.additional_targets).toHaveLength(2);
  expect(writes[0].s3.additional_targets[1]).toMatchObject({
    bucket: 'new-disabled',
    enabled: false,
  });
  await waitFor(() =>
    expect(within(region).getAllByLabelText('S3 Bucket')[1]).toHaveValue(
      'new-disabled',
    ),
  );
  fireEvent.click(within(region).getAllByRole('button', { name: '删除' })[0]);
  fireEvent.click(await screen.findByRole('button', { name: '确认' }));
  await waitFor(() =>
    expect(within(region).getByLabelText('S3 Bucket')).toHaveValue(
      'new-disabled',
    ),
  );
  fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
  await waitFor(() => expect(writes).toHaveLength(2));
  expect(writes[1].s3.additional_targets).toHaveLength(1);
  expect(writes[1].s3.bucket).toBe('primary');
});

test('editing the primary target discards a late rotation status and excludes other credentials from the request', async () => {
  const s3 = { ...fixture(), rotation_enabled: true };
  let finish;
  let rotationPayload;
  api.defaults.adapter = async (config) => {
    if (config.url.endsWith('/s3/rotation_status')) {
      rotationPayload = JSON.parse(config.data);
      return new Promise((resolve) => {
        finish = () =>
          resolve(
            response(config, {
              success: true,
              data: { next_dir: 'stale-primary-directory' },
            }),
          );
      });
    }
    if (config.url.endsWith('/summary')) {
      return response(config, {
        success: true,
        data: { settings: { s3 }, summary: {} },
      });
    }
    if (config.url === '/api/conversation_logs') {
      return response(config, { success: true, data: { items: [], total: 0 } });
    }
    return response(config, { success: true, data: null });
  };
  render(<ConversationLog />);
  fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
  await waitFor(() => expect(finish).toBeTypeOf('function'));
  expect(rotationPayload.bucket).toBe('primary');
  expect(rotationPayload).not.toHaveProperty('additional_targets');
  expect(JSON.stringify(rotationPayload)).not.toContain('fake-backup-secret');
  const primaryBucket = screen.getAllByLabelText('S3 Bucket')[0];
  fireEvent.change(primaryBucket, { target: { value: 'edited-primary' } });
  await act(async () => {
    finish();
  });
  expect(primaryBucket).toHaveValue('edited-primary');
  expect(
    screen.queryByText('stale-primary-directory/'),
  ).not.toBeInTheDocument();
});
