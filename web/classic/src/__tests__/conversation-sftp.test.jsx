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
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, expect, test, vi } from 'vitest';
import './companion-semi-test-setup';
import { api } from '@/lib/http-client';
import SFTPDelivery from '../pages/ConversationLog/SFTPDelivery';

const adapter = api.defaults.adapter;
afterEach(() => {
  api.defaults.adapter = adapter;
  vi.unstubAllGlobals();
});

function reply(config, data) {
  return {
    data: {
      success: true,
      data: {
        channels: 0,
        pending: 0,
        held: 0,
        returned: 0,
        batches: [],
        rejects: [],
        ...data,
      },
    },
    headers: {},
    status: 200,
    statusText: 'OK',
    config,
  };
}
test('only the active SFTP tab loads receipts; disabled mode explains setup', async () => {
  const paths = [];
  api.defaults.adapter = async (config) => {
    paths.push(config.url);
    return reply(config, { mode: 'off' });
  };
  const view = render(<SFTPDelivery active={false} />);
  expect(paths).toEqual([]);
  view.rerender(<SFTPDelivery active />);
  expect(await screen.findByText(/CONVERSATION_SFTP_CONFIG/)).toBeTruthy();
  expect(paths).toEqual(['/api/conversation_logs/sftp']);
  expect(screen.getByText('No packages yet')).toBeTruthy();
  expect(screen.getByText('No preflight rejects')).toBeTruthy();
});
test('backfill keeps both dates; failed refresh preserves returned package and reject reason', async () => {
  let calls = 0;
  api.defaults.adapter = async (config) => {
    if (++calls > 1) throw new Error('untrusted remote error');
    return reply(config, {
      mode: 'pilot',
      state: 'pilot_sent',
      returned: 1,
      batches: [
        {
          id: 7,
          source_day: '2026-12-10',
          directory: '2026-12-17',
          records: 300,
          size: 5000,
          status: 'returned',
        },
      ],
      attention: [
        {
          id: 2,
          source_day: '2026-12-10',
          directory: '2026-12-11',
          records: 5,
          size: 255,
          status: 'publishing',
          digest: 'a'.repeat(64),
        },
      ],
      rejects: [
        { date: '2026-12-16', reason: 'request_id', rejected: 120 },
        { date: '2026-12-16', reason: 'rounds', rejected: 19 },
        { date: '2026-12-16', reason: 'agent', rejected: 3 },
        { date: '2026-12-16', reason: 'encrypted', rejected: 7 },
        { date: '2026-12-16', reason: 'signature', rejected: 1 },
      ],
    });
  };
  render(<SFTPDelivery active />);
  expect(await screen.findByText('batch_00007.tar.gz')).toBeTruthy();
  expect(screen.getAllByText('2026-12-10')).toHaveLength(2);
  expect(screen.getByText('Older packages requiring attention')).toBeTruthy();
  expect(screen.getByText('SHA256: ' + 'a'.repeat(64))).toBeTruthy();
  expect(screen.getByText('/upload/2026-12-17/')).toBeTruthy();
  expect(screen.getByText('Invalid response ID')).toBeTruthy();
  expect(
    screen.getByText(/Automatic masking is only a first pass/),
  ).toBeTruthy();
  expect(screen.getByText('Fewer than two user turns')).toBeTruthy();
  expect(screen.getByText('No matched tool call and result')).toBeTruthy();
  expect(screen.getByText('GPT encrypted content missing')).toBeTruthy();
  expect(screen.getByText('Claude signature missing')).toBeTruthy();
  expect(screen.getByText(/\.reason\.txt/)).toBeTruthy();
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  await waitFor(() =>
    expect(screen.getByText('Could not refresh delivery status')).toBeTruthy(),
  );
  expect(screen.getByText('batch_00007.tar.gz')).toBeTruthy();
  expect(screen.queryByText('untrusted remote error')).toBeNull();
});

const connection = {
  host: 'files.example.org',
  username: 'demo',
  password_saved: true,
  port: 22,
  protocol: 'SFTP',
  directory: '/upload',
  provider_code: 'month',
  revision: 'a',
};
function tls() {
  vi.stubGlobal('location', new URL('https://console.example.org/'));
}
test('seven connection fields save only connection data and discard the password after success', async () => {
  tls();
  let saved = connection;
  let body;
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') {
      body = JSON.parse(config.data);
      saved = { ...connection, username: body.username, revision: 'b' };
      return { ...reply(config, {}), data: { success: true, data: saved } };
    }
    return reply(config, { can_edit: true, connection: saved, mode: 'off' });
  };
  render(<SFTPDelivery active />);
  const user = await screen.findByLabelText('Username');
  const pw = screen.getByLabelText('Password');
  expect(pw.value).toBe('');
  expect(pw.type).toBe('password');
  expect(screen.getByLabelText('Server address').value).toBe(connection.host);
  for (const label of ['22', 'SFTP', '/upload', 'month'])
    expect(screen.getByText(label)).toBeTruthy();
  const save = screen.getByRole('button', { name: 'Save SFTP settings' });
  fireEvent.change(pw, { target: { value: 'temporary' } });
  fireEvent.change(user, { target: { value: 'newuser' } });
  expect(pw.value).toBe('');
  expect(save.disabled).toBe(true);
  fireEvent.change(pw, { target: { value: 'test-only' } });
  fireEvent.click(save);
  expect(await screen.findByText('SFTP connection saved.')).toBeTruthy();
  expect(body).toEqual({
    host: connection.host,
    username: 'newuser',
    password: 'test-only',
    revision: 'a',
    port: 22,
    protocol: 'SFTP',
    directory: '/upload',
    provider_code: 'month',
  });
  expect(pw.value).toBe('');
  expect(save.disabled).toBe(true);
});
test('failed save clears the secret without echoing errors or losing the address', async () => {
  tls();
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') throw new Error('confidential');
    return reply(config, { can_edit: true, connection, mode: 'queue' });
  };
  render(<SFTPDelivery active />);
  const pw = await screen.findByLabelText('Password');
  fireEvent.change(pw, { target: { value: 'dummy' } });
  fireEvent.click(screen.getByRole('button', { name: 'Save SFTP settings' }));
  expect(await screen.findByText('Could not save SFTP settings.')).toBeTruthy();
  expect(screen.queryByText('confidential')).toBeNull();
  expect(pw.value).toBe('');
  expect(screen.getByLabelText('Username').value).toBe('demo');
});
test('no secrets on HTTP and no stale edits after background refresh', async () => {
  let rev = 'a';
  api.defaults.adapter = async (config) =>
    reply(config, {
      mode: 'off',
      can_edit: true,
      connection: { ...connection, revision: rev },
    });
  const view = render(<SFTPDelivery active />);
  expect((await screen.findByLabelText('Password')).disabled).toBe(true);
  view.unmount();
  tls();
  render(<SFTPDelivery active />);
  fireEvent.change(await screen.findByLabelText('Username'), {
    target: { value: 'unsaved' },
  });
  rev = 'b';
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  expect(
    await screen.findByText(
      'Settings changed. Reload this page before saving.',
    ),
  ).toBeTruthy();
  expect(screen.getByLabelText('Username').value).toBe('unsaved');
  expect(
    screen.getByRole('button', { name: 'Save SFTP settings' }).disabled,
  ).toBe(true);
});
