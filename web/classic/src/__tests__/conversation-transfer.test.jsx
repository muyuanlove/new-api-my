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
import { act, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, expect, test, vi } from 'vitest';
import './companion-semi-test-setup';
import { api } from '@/lib/http-client';
import S3UploadLogs from '../pages/ConversationLog/S3UploadLogs';
import ExportJobs from '../pages/ConversationLog/ExportJobs';
import { timestamp2string } from '../helpers';

const originalAdapter = api.defaults.adapter;
afterEach(() => {
  api.defaults.adapter = originalAdapter;
  vi.useRealTimers();
});

async function openToolReport(report) {
  const job = {
    job_id: 'tool-fill-local',
    status: 'completed',
    mode: 'api_hijack_jsonl',
    quality_report_json: JSON.stringify(report),
  };
  api.defaults.adapter = async (config) => ({
    data: {
      success: true,
      data: config.url.endsWith('/export_jobs')
        ? { items: [job], total: 1 }
        : job,
    },
    headers: {},
    status: 200,
    statusText: 'OK',
    config,
  });
  render(<ExportJobs />);
  fireEvent.click(await screen.findByRole('button', { name: /详情/ }));
}

test('job detail distinguishes repaired tool definitions from conflicts and unchecked records', async () => {
  await openToolReport({
    scope: 'api_tool_fill',
    tool_fill: {
      checked_records: 17,
      unchecked_records: 1,
      gap_records: 6,
      missing_before: 8,
      filled: 5,
      same_session: 2,
      cross_session: 3,
      remaining: 3,
      remaining_records: 2,
      ambiguous: 1,
      incompatible: 1,
      fill_rate: 0.625,
    },
  });
  const panel = await screen.findByRole('region', {
    name: 'Tool definition coverage',
  });
  expect(panel).toHaveTextContent('5 / 8');
  expect(panel).toHaveTextContent('62.5%');
  expect(panel).toHaveTextContent('Same session: 2');
  expect(panel).toHaveTextContent('Other sessions: 3');
  expect(panel).toHaveTextContent('3 unresolved in 2 records');
  expect(panel).toHaveTextContent('Unchecked records: 1');
  expect(panel).toHaveTextContent('Ambiguous: 1');
  expect(panel).toHaveTextContent('Incompatible: 1');
});

test('job detail does not claim a success percentage when nothing needed filling', async () => {
  await openToolReport({
    scope: 'api_tool_fill',
    tool_fill: {
      checked_records: 2,
      missing_before: 0,
      filled: 0,
      remaining: 0,
    },
  });
  const panel = await screen.findByRole('region', {
    name: 'Tool definition coverage',
  });
  expect(panel).toHaveTextContent('No missing definitions');
  expect(panel).not.toHaveTextContent('%');
});

test('an older API job without a saved tool report still has its original empty state', async () => {
  await openToolReport(undefined);
  expect(await screen.findByText(/API Hijack JSONL 不生成/)).toBeVisible();
  expect(
    screen.queryByRole('region', { name: 'Tool definition coverage' }),
  ).toBeNull();
});

function listUploads(items) {
  api.defaults.adapter = async (config) => ({
    data: { success: true, data: { items, total: items.length } },
    headers: {},
    status: 200,
    statusText: 'OK',
    config,
  });
}

test('retry progress counts only S3-confirmed bytes and distinguishes the two activity timestamps', async () => {
  listUploads([
    {
      id: 1,
      file_name: 'active.gz',
      status: 'uploading',
      transfer: {
        phase: 'sending',
        part: 2,
        parts: 4,
        attempt: 3,
        confirmed: 256,
        sent: 128,
        total: 1024,
        last_progress: 1700000000,
        heartbeat: 1700000020,
      },
    },
  ]);
  render(<S3UploadLogs />);
  const row = within(await screen.findByRole('row', { name: /active.gz/ }));
  expect(
    row.getByRole('progressbar', { name: 'S3 confirmed progress' }),
  ).toHaveAttribute('aria-valuenow', '25');
  expect(row.getByText('S3 confirmed: 256 B / 1.00 KB')).toBeVisible();
  expect(row.getByText(/passed to HTTP/)).toHaveTextContent('128 B');
  expect(row.getByText('Attempt 3 · retries 2')).toBeVisible();
  expect(row.getByText('Part 2/4')).toBeVisible();
  expect(row.getByText('Sending request body')).toBeVisible();
  const columns = screen.getAllByRole('columnheader');
  for (const [label, ts] of [
    ['Last heartbeat', 1700000020],
    ['Last progress', 1700000000],
  ]) {
    const index = columns.indexOf(
      screen.getByRole('columnheader', { name: label }),
    );
    expect(row.getAllByRole('gridcell')[index]).toHaveTextContent(
      timestamp2string(ts),
    );
  }
});

test('upload speed is formatted only for an active sending attempt with a valid sample', async () => {
  const cases = [
    ['uploading', 'sending', 0, '0 B/s'],
    ['uploading', 'sending', 128, '128 B/s'],
    ['uploading', 'sending', 1536, '1.50 KB/s'],
    ['uploading', 'sending', 2 * 1024 ** 2, '2.00 MB/s'],
    ['uploading', 'sending', undefined, '—'],
    ['uploading', 'sending', null, '—'],
    ['uploading', 'sending', -1, '—'],
    ['uploading', 'sending', '512', '—'],
    ['uploading', 'sending', Infinity, '—'],
    ['uploading', 'waiting_response', 512, '—'],
    ['uploading', 'retrying', 512, '—'],
    ['uploading', 'initiating', 512, '—'],
    ['uploading', 'completing', 512, '—'],
    ['succeeded', 'sending', 512, '—'],
    ['failed', 'sending', 512, '—'],
    ['pending', 'sending', 512, '—'],
  ];
  listUploads(
    cases.map(([status, phase, rate], i) => ({
      id: i + 1,
      file_name: `speed-${i}.gz`,
      status,
      transfer: { phase, attempt: 2, upload_bytes_per_second: rate },
    })),
  );
  render(<S3UploadLogs />);
  await screen.findByText('speed-0.gz');
  const index = screen.getAllByRole('columnheader').indexOf(
    screen.getByRole('columnheader', {
      name: 'Upload speed (current attempt)',
    }),
  );
  for (const [i, [, , , expected]] of cases.entries()) {
    const row = screen.getByText(`speed-${i}.gz`).closest('tr');
    expect(within(row).getAllByRole('gridcell')[index].textContent).toBe(
      expected,
    );
  }
});

test('refresh removes live details when the API no longer supplies a snapshot', async () => {
  const item = { id: 1, file_name: 'completed.gz', status: 'uploading' };
  listUploads([
    {
      ...item,
      transfer: {
        total: 1024,
        confirmed: 0,
        sent: 1024,
        attempt: 1,
        phase: 'sending',
        upload_bytes_per_second: 512,
      },
    },
  ]);
  render(<S3UploadLogs />);
  expect(await screen.findByRole('progressbar')).toHaveAttribute(
    'aria-valuenow',
    '0',
  );
  expect(screen.getByText('512 B/s')).toBeVisible();
  listUploads([{ ...item, status: 'succeeded' }]);
  fireEvent.click(screen.getByRole('button', { name: /刷新$/ }));
  expect(await screen.findByText('成功')).toBeVisible();
  expect(screen.queryByRole('progressbar')).not.toBeInTheDocument();
  expect(screen.queryByText(/passed to HTTP/)).not.toBeInTheDocument();
  expect(screen.queryByText(/retries/)).not.toBeInTheDocument();
  expect(screen.queryByText('512 B/s')).not.toBeInTheDocument();
});

test('visible panel polls every 10 seconds, pauses when hidden, and ignores a late poll after filtering', async () => {
  vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
  const reply = (config, phase, file_name = 'original.gz') => ({
    data: {
      success: true,
      data: {
        total: 1,
        items: [
          {
            id: 1,
            file_name,
            status: 'uploading',
            transfer: {
              phase,
              total: 1024,
              confirmed: phase === 'completing' ? 1024 : 0,
            },
          },
        ],
      },
    },
    status: 200,
    statusText: 'OK',
    headers: {},
    config,
  });
  let finishPoll;
  const adapter = vi
    .fn()
    .mockImplementationOnce(async (config) => reply(config, 'initiating'))
    .mockImplementationOnce(async (config) => reply(config, 'completing'))
    .mockImplementationOnce(
      (config) =>
        new Promise((resolve) => {
          finishPoll = () => resolve(reply(config, 'sending', 'stale.gz'));
        }),
    )
    .mockImplementation(async (config) =>
      reply(config, 'sending', config.params.job_id + '.gz'),
    );
  api.defaults.adapter = adapter;
  const { rerender } = render(<S3UploadLogs />);
  await act(async () => {});
  expect(screen.getByText('Initiating multipart upload')).toBeVisible();
  fireEvent.change(screen.getByPlaceholderText('Job ID'), {
    target: { value: 'filtered' },
  });
  await act(async () => vi.advanceTimersByTime(9999));
  expect(adapter).toHaveBeenCalledTimes(1);
  await act(async () => vi.advanceTimersByTime(1));
  expect(
    screen.getByText(
      'All parts confirmed; waiting for S3 to complete the object',
    ),
  ).toBeVisible();
  expect(screen.queryByText(/passed to HTTP/)).not.toBeInTheDocument();
  expect(adapter.mock.calls[1][0].params).toEqual({ p: 1, page_size: 50 });
  await act(async () => vi.advanceTimersByTime(10000));
  await act(async () => vi.advanceTimersByTime(10000));
  expect(adapter).toHaveBeenCalledTimes(3);
  fireEvent.click(screen.getByRole('button', { name: '筛选' }));
  await act(async () => {});
  expect(screen.getByText('filtered.gz')).toBeVisible();
  await act(async () => finishPoll());
  expect(screen.queryByText('stale.gz')).not.toBeInTheDocument();
  rerender(<S3UploadLogs active={false} />);
  await act(async () => vi.advanceTimersByTime(30000));
  expect(adapter).toHaveBeenCalledTimes(4);
  rerender(<S3UploadLogs />);
  await act(async () => {});
  expect(adapter.mock.calls[4][0].params.job_id).toBe('filtered');
});
