/*
Copyright (C) 2023-2026 QuantumNous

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
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from '@tanstack/react-router'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, test } from 'vitest'

import { AuthenticatedLayout } from '@/components/layout'
import { DirectionProvider } from '@/context/direction-provider'
import { ThemeCustomizationProvider } from '@/context/theme-customization-provider'
import { ThemeProvider } from '@/context/theme-provider'
import { api } from '@/lib/api'
import { useAuthStore } from '@/stores/auth-store'

import { ConversationLogs } from '..'

const originalAdapter = api.defaults.adapter
let client: QueryClient

afterEach(() => {
  client?.clear()
  api.defaults.adapter = originalAdapter
  useAuthStore.getState().auth.reset()
  document.cookie = 'sidebar_state=; max-age=0; path=/'
})

test('opening conversation logs keeps the shared sidebar and can navigate back to channels', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'operator', role: 100 })
  api.defaults.adapter = async (config) => ({
    data: {
      success: true,
      data:
        ({ '/api/status': {}, '/api/notice': '' } as Record<string, unknown>)[
          config.url ?? ''
        ] ?? [],
    },
    status: 200,
    statusText: 'OK',
    headers: {},
    config,
  })
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  client.setQueryData(['status'], {})
  const root = createRootRoute({ component: AuthenticatedLayout })
  const logs = createRoute({
    getParentRoute: () => root,
    path: '/console/conversation-logs',
    component: ConversationLogs,
  })
  const channels = createRoute({
    getParentRoute: () => root,
    path: '/channels',
    component: () => <h1>Channel list</h1>,
  })
  const router = createRouter({
    routeTree: root.addChildren([logs, channels]),
    history: createMemoryHistory({ initialEntries: ['/channels'] }),
  })
  render(
    <QueryClientProvider client={client}>
      <ThemeProvider>
        <DirectionProvider>
          <ThemeCustomizationProvider>
            <RouterProvider router={router} />
          </ThemeCustomizationProvider>
        </DirectionProvider>
      </ThemeProvider>
    </QueryClientProvider>
  )
  const user = userEvent.setup()
  await user.click(
    await screen.findByRole('link', { name: 'Conversation Logs' })
  )
  const frame = await screen.findByTitle('Conversation Logs')
  expect(frame).toHaveAttribute('src', '/console/conversation-logs/content')
  expect(frame).toHaveClass('min-h-0', 'flex-1')
  const currentLink = screen.getByRole('link', { name: 'Conversation Logs' })
  expect(currentLink).toHaveAttribute('data-active')
  await user.click(screen.getByRole('link', { name: 'Channels' }))
  expect(
    await screen.findByRole('heading', { name: 'Channel list' })
  ).toBeVisible()
  await waitFor(() =>
    expect(screen.queryByTitle('Conversation Logs')).not.toBeInTheDocument()
  )
})
