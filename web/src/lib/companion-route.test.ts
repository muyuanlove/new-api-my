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
import { describe, expect, test } from 'vitest'

import { resolveCompanionRoute } from './companion-route'

describe('companion document routes', () => {
  test('loads only the preserved companion pages and retains search and hash', () => {
    expect(resolveCompanionRoute('/console/conversation-logs')).toBeNull()
    expect(
      resolveCompanionRoute(
        '/console/conversation-logs/content/?tab=exports#jobs'
      )
    ).toBe('/console/conversation-logs/content?tab=exports#jobs')
  })

  test('does not redirect modern routes, lookalikes, assets or external URLs', () => {
    for (const href of [
      '/dashboard',
      '/console/channel',
      '/console/conversation-logs/extra',
      '/model-status',
      '/model-status/',
      '/model-status?hours=24',
      '/model-status-other',
      '/classic-assets/index.js',
      '//other.example/model-status',
      'https://other.example/console/conversation-logs',
    ]) {
      expect(resolveCompanionRoute(href)).toBeNull()
    }
  })
})
