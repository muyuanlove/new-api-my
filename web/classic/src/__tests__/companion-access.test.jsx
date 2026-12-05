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
import { cleanup, render, renderHook, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { useAuthStore } from '@/stores/auth-store';
import { api } from '@/lib/http-client';
import CompanionApp from '../CompanionApp';
import { useNavigation } from '../hooks/common/useNavigation';

const originalAdapter = api.defaults.adapter;
beforeEach(() => {
  window.history.replaceState({}, '', '/console/conversation-logs');
  useAuthStore.getState().auth.reset('complete');
});
afterEach(() => {
  cleanup();
  api.defaults.adapter = originalAdapter;
  useAuthStore.getState().auth.reset('complete');
  vi.restoreAllMocks();
});
function setUser(role) {
  useAuthStore.getState().auth.setBundle({
    access_token: 'test-memory-token',
    token_type: 'Bearer',
    access_expires_at: Math.floor(Date.now() / 1000) + 600,
    user: { id: 42, username: 'operator', role },
    session: {
      sid: 'test-session',
      current: true,
      login_method: 'password',
      ip: '127.0.0.1',
      user_agent: 'test',
      created_at: 1,
      last_active_at: 1,
      expires_at: Math.floor(Date.now() / 1000) + 600,
    },
  });
}
test('legacy header settings cannot restore the removed model status entry', () => {
  const { result } = renderHook(() =>
    useNavigation((key) => key, '', { modelStatus: true, console: true }),
  );
  expect(result.current.mainNavLinks.map((link) => link.to)).toEqual([
    '/console',
  ]);
});

test('anonymous users see sign-in without issuing storage requests', async () => {
  const request = vi.fn();
  api.defaults.adapter = request;
  render(<CompanionApp />);
  expect(await screen.findByRole('button', { name: 'Sign In' })).toBeVisible();
  expect(request).not.toHaveBeenCalled();
});
test('non-root users cannot mount the storage management page or fetch its data', async () => {
  setUser(10);
  const request = vi.fn();
  api.defaults.adapter = request;
  render(<CompanionApp />);
  expect(
    await screen.findByText('No permission to perform this action'),
  ).toBeVisible();
  expect(request).not.toHaveBeenCalled();
});

test('embedded content omits standalone navigation and still denies non-root access', async () => {
  window.history.replaceState({}, '', '/console/conversation-logs/content');
  setUser(10);
  const request = vi.fn();
  api.defaults.adapter = request;
  render(<CompanionApp />);
  expect(
    await screen.findByText('No permission to perform this action'),
  ).toBeVisible();
  expect(
    screen.queryByRole('button', { name: 'Dashboard' }),
  ).not.toBeInTheDocument();
  expect(request).not.toHaveBeenCalled();
});
