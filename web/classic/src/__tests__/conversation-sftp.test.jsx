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
    return reply(config, {
      mode: 'off',
      can_switch: true,
      can_edit: true,
      connection: { ...connection, password_saved: false },
    });
  };
  const view = render(<SFTPDelivery active={false} />);
  expect(paths).toEqual([]);
  view.rerender(<SFTPDelivery active />);
  expect(
    await screen.findByText('Save the connection before enabling delivery.'),
  ).toBeTruthy();
  expect(screen.getByLabelText('Enable SFTP delivery').disabled).toBe(true);
  expect(paths).toEqual(['/api/conversation_logs/sftp']);
  expect(screen.getByText('No packages yet')).toBeTruthy();
  expect(screen.getByText('No preflight rejects')).toBeTruthy();
});
test('automatic delivery distinguishes the open package from successful uploads', async () => {
  api.defaults.adapter = async (config) =>
    reply(config, {
      mode: 'automatic',
      state: 'collecting',
      pending: 901,
      current_package: {
        bytes: 63.5 * 1024 ** 2,
        target_bytes: 92 * 1024 ** 2,
        records: 901,
      },
      today: {
        qualified: 901,
        packages: 2,
        records: 582,
        bytes: 126 * 1024 ** 2,
        last_sent_at: Date.parse('2026-12-17T16:00:00Z') / 1000,
      },
    });
  render(<SFTPDelivery active />);
  expect(await screen.findByText('Collecting records')).toBeTruthy();
  expect(screen.getByText('63.50 MiB / 92.00 MiB')).toBeTruthy();
  expect(screen.getByText('901 records')).toBeTruthy();
  expect(screen.getByText('126.00 MiB')).toBeTruthy();
  expect(screen.getByText('582')).toBeTruthy();
  expect(screen.getByText(/at 00:00 Beijing time/)).toBeTruthy();
  expect(screen.getByText(/Last successful upload.*00:00:00/)).toBeTruthy();
});

test('empty package reports zero volume and no previous successful upload', async () => {
  api.defaults.adapter = async (config) =>
    reply(config, {
      mode: 'automatic',
      state: 'idle',
      current_package: { bytes: 0, target_bytes: 92 * 1024 ** 2, records: 0 },
      today: {
        qualified: 0,
        packages: 0,
        records: 0,
        bytes: 0,
        last_sent_at: 0,
      },
    });
  render(<SFTPDelivery active />);
  expect(await screen.findByText('0 B / 92.00 MiB')).toBeTruthy();
  expect(screen.getByText(/Last successful upload.*—/)).toBeTruthy();
  expect(screen.queryByText('Collecting records')).toBeNull();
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
    screen.getByText(/All models .*Automatic masking is only a first pass/),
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
test.each(['http', 'https'])(
  'save connection data over %s and discard the password after success',
  async (scheme) => {
    vi.stubGlobal('location', new URL(`${scheme}://console.example.org/`));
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
  },
);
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
test('no stale edits after background refresh', async () => {
  let rev = 'a';
  api.defaults.adapter = async (config) =>
    reply(config, {
      mode: 'off',
      can_edit: true,
      connection: { ...connection, revision: rev },
    });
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

test('the delivery switch immediately starts automatic mode and stops without sending credentials', async () => {
  let mode = 'off';
  let revision = 'a';
  const sent = [];
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') {
      sent.push({ url: config.url, body: JSON.parse(config.data) });
      mode = mode === 'off' ? 'automatic' : 'off';
      revision = mode === 'off' ? 'c' : 'b';
      return {
        ...reply(config, {}),
        data: { success: true, data: { ...connection, revision } },
      };
    }
    return reply(config, {
      mode,
      can_switch: true,
      can_edit: true,
      connection: { ...connection, revision },
    });
  };
  render(<SFTPDelivery active />);
  const toggle = await screen.findByLabelText('Enable SFTP delivery');
  fireEvent.click(toggle);
  expect(await screen.findByText('Automatic delivery')).toBeTruthy();
  fireEvent.click(toggle);
  expect(await screen.findByText('Off')).toBeTruthy();
  expect(sent).toEqual([
    {
      url: '/api/conversation_logs/sftp/enabled',
      body: { enabled: true, revision: 'a' },
    },
    {
      url: '/api/conversation_logs/sftp/enabled',
      body: { enabled: false, revision: 'b' },
    },
  ]);
  expect(screen.getByLabelText('Password').value).toBe('');
});

test('failed activation keeps the switch off and reports the missing channels', async () => {
  api.defaults.adapter = async (config) => {
    if (config.method === 'put')
      throw { response: { data: { code: 'SFTP_CHANNELS' } } };
    return reply(config, {
      mode: 'off',
      can_edit: true,
      can_switch: true,
      connection,
    });
  };
  render(<SFTPDelivery active />);
  fireEvent.click(await screen.findByLabelText('Enable SFTP delivery'));
  expect(
    await screen.findByText(
      'Enable capture on at least one authorized channel first.',
    ),
  ).toBeTruthy();
  expect(screen.getByText('Off')).toBeTruthy();
  expect(screen.queryByText('Automatic delivery')).toBeNull();
});
