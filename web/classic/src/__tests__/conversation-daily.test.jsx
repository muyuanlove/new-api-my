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
import i18next from 'i18next';
import './companion-semi-test-setup';
import { api } from '@/lib/http-client';
import DailyStats from '../pages/ConversationLog/DailyStats';

const originalAdapter = api.defaults.adapter;
const GiB = 1024 ** 3;
afterEach(async () => {
  api.defaults.adapter = originalAdapter;
  vi.useRealTimers();
  vi.restoreAllMocks();
  await act(() => i18next.changeLanguage('en'));
});

function volumeDay(date, overrides = {}) {
  return {
    date,
    capture_coverage: 'tracked',
    captured_records: 0,
    captured_bytes: 0,
    backup_records: 0,
    backup_bytes: 0,
    bucket_objects: 0,
    bucket_bytes: 0,
    buckets: [],
    ...overrides,
  };
}

function response(config, days) {
  return {
    data: {
      success: true,
      data: { capture_since: '2026-12-13 22:30:00', days },
    },
    headers: {},
    status: 200,
    statusText: 'OK',
    config,
  };
}

test('daily totals separate raw, completed and replicated sizes and distinguish unknown from zero', async () => {
  api.defaults.adapter = async (config) =>
    response(config, [
      volumeDay('2026-12-14', {
        captured_bytes: 3 * GiB,
        captured_records: 9000,
        backup_bytes: GiB,
        backup_records: 100,
        bucket_bytes: 2 * GiB,
        bucket_objects: 2,
        buckets: [
          { bucket: 'east', bytes: GiB, objects: 1 },
          { bucket: 'west', bytes: GiB, objects: 1 },
        ],
      }),
      volumeDay('2026-12-13', {
        capture_coverage: 'partial',
        captured_bytes: GiB,
        captured_records: 12,
      }),
      volumeDay('2026-12-12', {
        capture_coverage: 'unavailable',
        backup_bytes: 512 * 1024 ** 2,
      }),
    ]);
  render(<DailyStats active />);
  expect(await screen.findByText('Today · 2026-12-14')).toBeVisible();
  expect(screen.getByText('Tracked total: 4.00 GiB')).toBeVisible();
  expect(screen.getByText('3-day total: 1.50 GiB')).toBeVisible();
  expect(screen.getByText('3-day total: 2.00 GiB')).toBeVisible();
  const day = within(screen.getByText('2026-12-14').closest('tr'));
  expect(day.getByText('3.00 GiB')).toBeVisible();
  expect(day.getByText('9,000 records')).toBeVisible();
  expect(day.getByText('1.00 GiB')).toBeVisible();
  expect(day.getByText('2.00 GiB')).toBeVisible();
  expect(day.getByText('2 files')).toBeVisible();
  expect(screen.getByText('Partial day')).toBeVisible();
  expect(screen.getByText(/2026-12-13 22:30:00/)).toBeVisible();
  const older = within(screen.getByText('2026-12-12').closest('tr'));
  expect(older.getByText('—')).toBeVisible();
  expect(older.getByText('0 B')).toBeVisible();
  expect(older.getByText('512.00 MiB')).toBeVisible();
  const buckets = screen.getByRole('button', { name: 'Show by bucket' });
  expect(buckets).toHaveAttribute('aria-pressed', 'false');
  expect(day.queryByText('east')).not.toBeInTheDocument();
  fireEvent.click(buckets);
  expect(buckets).toHaveAttribute('aria-pressed', 'true');
  expect(day.getByText('east')).toBeVisible();
  expect(day.getByText('west')).toBeVisible();
  fireEvent.click(buckets);
  expect(day.queryByText('west')).not.toBeInTheDocument();
});

test('changing interface languages preserves binary units and localizes numbers without reloading', async () => {
  const adapter = vi.fn(async (config) =>
    response(config, [
      volumeDay('2026-12-14', {
        captured_bytes: 109.5 * GiB,
        captured_records: 12345,
      }),
    ]),
  );
  api.defaults.adapter = adapter;
  render(<DailyStats active />);
  await screen.findByText('Today · 2026-12-14');
  for (const [language, locale] of [
    ['zhCN', 'zh-CN'],
    ['zhTW', 'zh-TW'],
    ['fr', 'fr'],
    ['ja', 'ja'],
    ['ru', 'ru'],
    ['vi', 'vi'],
    ['invalid_locale', undefined],
    ['en', 'en'],
  ]) {
    await act(async () => {
      await i18next.changeLanguage(language);
    });
    const row = within(screen.getByText('2026-12-14').closest('tr'));
    const number = new Intl.NumberFormat(locale, {
      minimumFractionDigits: 2,
    }).format(109.5);
    expect(row.getByText(number + ' GiB')).toBeVisible();
    const records = new Intl.NumberFormat(locale).format(12345);
    expect(
      row.getByText(
        (_, el) =>
          el.textContent === records + ' records' && el.childElementCount === 0,
      ),
    ).toBeVisible();
  }
  expect(adapter).toHaveBeenCalledTimes(1);
});

test('changing the date range discards a late result for the previous range', async () => {
  let finish;
  const calls = [];
  api.defaults.adapter = (config) => {
    calls.push([config.url, config.params.days]);
    if (config.params.days === 7)
      return new Promise((resolve) => {
        finish = () => resolve(response(config, [volumeDay('2026-12-13')]));
      });
    return Promise.resolve(response(config, [volumeDay('2026-12-14')]));
  };
  await act(async () => {
    render(<DailyStats active />);
  });
  const monthly = screen.getByRole('button', { name: 'Last 30 days' });
  fireEvent.click(monthly);
  expect(await screen.findByText('Today · 2026-12-14')).toBeVisible();
  expect(monthly).toHaveAttribute('aria-pressed', 'true');
  await act(async () => finish());
  expect(screen.queryByText('2026-12-13')).not.toBeInTheDocument();
  expect(calls).toEqual([
    ['/api/conversation_logs/daily_stats', 7],
    ['/api/conversation_logs/daily_stats', 30],
  ]);
});

test('a failed request does not fabricate a zero day and can be retried', async () => {
  api.defaults.adapter = async (config) => response(config, []);
  render(<DailyStats active />);
  expect(
    await screen.findByText(/Could not update daily volumes/),
  ).toBeVisible();
  expect(screen.queryByText('0 B')).not.toBeInTheDocument();
  api.defaults.adapter = async (config) =>
    response(config, [volumeDay('2026-12-14')]);
  fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
  expect(await screen.findByText('Today · 2026-12-14')).toBeVisible();
  expect(
    screen.queryByText(/Could not update daily volumes/),
  ).not.toBeInTheDocument();
  expect(screen.getAllByText('0 B').length).toBeGreaterThan(0);
});

test('daily totals refresh on visible minutes only, and roll to the next server day', async () => {
  vi.useFakeTimers();
  const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(false);
  const adapter = vi.fn(async (config) =>
    response(config, [
      volumeDay(adapter.mock.calls.length === 1 ? '2026-12-13' : '2026-12-14'),
    ]),
  );
  api.defaults.adapter = adapter;
  const { rerender } = render(<DailyStats active={false} />);
  expect(adapter).not.toHaveBeenCalled();
  await act(async () => rerender(<DailyStats active />));
  expect(screen.getByText('Today · 2026-12-13')).toBeVisible();
  hidden.mockReturnValue(true);
  await act(async () => vi.advanceTimersByTimeAsync(60000));
  expect(adapter).toHaveBeenCalledTimes(1);
  hidden.mockReturnValue(false);
  await act(async () => {
    document.dispatchEvent(new Event('visibilitychange'));
  });
  expect(screen.getByText('Today · 2026-12-14')).toBeVisible();
  await act(async () => vi.advanceTimersByTimeAsync(60000));
  expect(adapter).toHaveBeenCalledTimes(3);
  rerender(<DailyStats active={false} />);
  await act(async () => vi.advanceTimersByTimeAsync(60000));
  expect(adapter).toHaveBeenCalledTimes(3);
});
