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
import { afterEach, expect, test, vi } from 'vitest';
import './companion-semi-test-setup';
import { Modal, Toast } from '@douyinfe/semi-ui';
import { api } from '@/lib/http-client';
import S3AdditionalTargets from '../pages/ConversationLog/S3AdditionalTargets';
import ConversationLog from '../pages/ConversationLog';
import PartitionPanel from '../pages/ConversationLog/PartitionPanel';
import {
  mergeS3FormValues,
  singleS3Target,
} from '../pages/ConversationLog/s3Settings';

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
      const root = roots.get(container);
      root?.unmount();
      roots.delete(container);
      return Boolean(root);
    },
  };
  return { ...bridge, default: bridge };
});
const originalAdapter = api.defaults.adapter;
afterEach(() => {
  act(() => {
    Toast.destroyAll();
    Modal.destroyAll();
  });
  // jsdom lacks AnimationEvent, so React subscribes to webkitAnimationEnd.
  // Complete the browser animation explicitly rather than waiting on a timer.
  for (const dialog of screen.queryAllByRole('dialog')) {
    fireEvent(dialog, new Event('webkitAnimationEnd', { bubbles: true }));
  }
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

// Exercise the real companion form with legacy settings that predate capacity deletion.
function mockConversationSettings(initialSettings, capacity) {
  let stored = initialSettings;
  const writes = [];
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') {
      stored = JSON.parse(config.data);
      writes.push(stored);
      return response(config, { success: true, data: stored });
    }
    if (config.url.endsWith('/summary')) {
      return response(config, {
        success: true,
        data: { settings: stored, summary: {}, capacity },
      });
    }
    if (config.url === '/api/conversation_logs') {
      return response(config, { success: true, data: { items: [], total: 0 } });
    }
    return response(config, { success: true, data: null });
  };
  return writes;
}

const capacitySwitchLabel = 'Capacity cleanup may delete unexported data';
const partitionSwitchLabel =
  'Discard rejected records in expired PostgreSQL partitions';
const capacityPausedTitle =
  'Conversation capture paused by capacity protection';

test('legacy age deletion does not enable capacity deletion, and cancelling capacity confirmation saves false', async () => {
  const writes = mockConversationSettings({
    retention_delete_unexported: true,
  });
  render(<ConversationLog />);
  fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
  const ageSwitch = screen.getByRole('switch', {
    name: '时间清理删除未导出数据',
  });
  const capacitySwitch = screen.getByRole('switch', {
    name: capacitySwitchLabel,
  });
  await waitFor(() => expect(ageSwitch).toBeChecked());
  expect(capacitySwitch).not.toBeChecked();
  fireEvent.click(capacitySwitch);
  const dialog = await screen.findByRole('dialog');
  expect(dialog).toHaveTextContent(
    'including records whose backup failed in any S3 bucket',
  );
  expect(dialog).toHaveTextContent('Lost data cannot be recovered.');
  expect(capacitySwitch).not.toBeChecked();
  fireEvent.click(within(dialog).getByRole('button', { name: 'cancel' }));
  fireEvent(dialog, new Event('webkitAnimationEnd', { bubbles: true }));
  await waitFor(() =>
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
  );
  fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
  await waitFor(() => expect(writes).toHaveLength(1));
  expect(writes[0]).toMatchObject({
    retention_delete_unexported: true,
    capacity_delete_unexported: false,
  });
});

test('enabling both row cleanup policies does not authorize discarding rejected partition rows, including after cancellation', async () => {
  const writes = mockConversationSettings({
    retention_delete_unexported: true,
    capacity_delete_unexported: true,
  });
  render(<ConversationLog />);
  fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
  await waitFor(() =>
    expect(
      screen.getByRole('switch', { name: capacitySwitchLabel }),
    ).toBeChecked(),
  );
  const toggle = screen.getByRole('switch', { name: partitionSwitchLabel });
  expect(toggle).not.toBeChecked();
  fireEvent.click(toggle);
  const dialog = await screen.findByRole('dialog');
  fireEvent.click(within(dialog).getByRole('button', { name: 'cancel' }));
  fireEvent(dialog, new Event('webkitAnimationEnd', { bubbles: true }));
  await waitFor(() =>
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
  );
  expect(toggle).not.toBeChecked();
  fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
  await waitFor(() => expect(writes).toHaveLength(1));
  expect(writes[0]).toMatchObject({
    retention_delete_unexported: true,
    capacity_delete_unexported: true,
    partition_discard_rejected: false,
  });
});

test.each([
  ['capacity_delete_unexported', capacitySwitchLabel],
  ['retention_delete_unexported', '时间清理删除未导出数据'],
  ['partition_discard_rejected', partitionSwitchLabel],
])(
  'confirming %s persists only that switch and disabling needs no confirmation',
  async (field, label) => {
    const defaults = {
      retention_delete_unexported: false,
      capacity_delete_unexported: false,
      partition_discard_rejected: false,
    };
    const writes = mockConversationSettings({ capture_enabled: false });
    render(<ConversationLog />);
    fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
    await waitFor(() =>
      expect(
        screen.getByRole('switch', { name: '启用会话日志采集' }),
      ).not.toBeChecked(),
    );
    const toggle = screen.getByRole('switch', { name: label });
    expect(toggle).not.toBeChecked();
    fireEvent.click(toggle);
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent(/permanently deletes/);
    if (field === 'partition_discard_rejected') {
      expect(dialog).toHaveTextContent('expired PostgreSQL partition');
      expect(dialog).toHaveTextContent('unexported invalid and non-compliant');
      expect(dialog).toHaveTextContent(
        'Any other unexported record still blocks',
      );
    }
    expect(toggle).not.toBeChecked();
    fireEvent.click(within(dialog).getByRole('button', { name: 'confirm' }));
    await waitFor(() => expect(toggle).toBeChecked());
    fireEvent(dialog, new Event('webkitAnimationEnd', { bubbles: true }));
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument(),
    );
    fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
    await waitFor(() => expect(writes).toHaveLength(1));
    expect(writes[0]).toMatchObject({ ...defaults, [field]: true });
    await waitFor(() =>
      expect(
        screen.getByRole('button', { name: /保存会话日志设置/ }),
      ).not.toBeDisabled(),
    );
    fireEvent.click(toggle);
    expect(toggle).not.toBeChecked();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /保存会话日志设置/ }));
    await waitFor(() => expect(writes).toHaveLength(2));
    expect(writes[1]).toMatchObject(defaults);
  },
);

test('full capacity warns about soft admission limits and clears after safe cleanup and refresh', async () => {
  const capacity = {
    max_bytes: 1024,
    storage_bytes: 2048,
    available: true,
    capture_paused: true,
  };
  mockConversationSettings({}, capacity);
  render(<ConversationLog />);
  expect(await screen.findByText(capacityPausedTitle)).toBeInTheDocument();
  expect(screen.getByText(/Storage 2.0 KB \/ 1.0 KB/)).toHaveTextContent(
    'accepted in-flight writes can exceed this soft watermark',
  );
  capacity.storage_bytes = 512;
  capacity.capture_paused = false;
  fireEvent.click(screen.getByRole('button', { name: /刷新$/ }));
  await waitFor(() =>
    expect(screen.queryByText(capacityPausedTitle)).not.toBeInTheDocument(),
  );
});

test('unavailable capacity statistics warn that admission is paused without presenting a zero usage reading', async () => {
  mockConversationSettings(
    {},
    {
      max_bytes: 1024,
      storage_bytes: 0,
      available: false,
      capture_paused: true,
    },
  );
  render(<ConversationLog />);
  expect(await screen.findByText(capacityPausedTitle)).toBeInTheDocument();
  expect(
    screen.getByText(/Capacity statistics are unavailable/),
  ).toHaveTextContent('until statistics recover');
  expect(screen.queryByText(/Storage 0 B/)).not.toBeInTheDocument();
});

test.each([
  ['absent', undefined],
  [
    'disabled',
    {
      max_bytes: 0,
      storage_bytes: 2048,
      available: false,
      capture_paused: true,
    },
  ],
  [
    'below the limit',
    {
      max_bytes: 4096,
      storage_bytes: 2048,
      available: true,
      capture_paused: false,
    },
  ],
])(
  'capacity that is %s does not show a pause warning',
  async (_label, capacity) => {
    mockConversationSettings({ capture_enabled: false }, capacity);
    render(<ConversationLog />);
    fireEvent.click(await screen.findByRole('tab', { name: /采集配置/ }));
    await waitFor(() =>
      expect(
        screen.getByRole('switch', { name: '启用会话日志采集' }),
      ).not.toBeChecked(),
    );
    expect(screen.queryByText(capacityPausedTitle)).not.toBeInTheDocument();
  },
);

test.each([false, true])(
  'an expired partition with rejected records follows server droppable=%s',
  async (droppable) => {
    api.defaults.adapter = async (config) =>
      response(config, {
        success: true,
        data: {
          partitioning_enabled: true,
          now: 30000,
          partitions: [
            {
              name: 'conversation_logs_p1000',
              start_ts: 1000,
              end_ts: 4600,
              reclaim_at: 19000,
              total: 1,
              invalid: 1,
              valid_pending: 0,
              droppable,
            },
          ],
        },
      });
    render(<PartitionPanel />);
    if (droppable) {
      expect(await screen.findByText('即将回收')).toBeInTheDocument();
      expect(screen.queryByText('保留中')).not.toBeInTheDocument();
    } else {
      expect((await screen.findAllByText('保留中')).length).toBeGreaterThan(0);
      expect(screen.queryByText('即将回收')).not.toBeInTheDocument();
    }
  },
);
