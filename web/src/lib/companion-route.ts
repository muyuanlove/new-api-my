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
const companionOrigin = 'https://companion-route.invalid'
const companionPaths = new Set([
  '/console/conversation-logs/content',
  '/model-status',
])

// A client-side navigation must load the companion HTML rather than rendering
// the modern SPA's not-found page (or its legacy /console/* redirect).
export function resolveCompanionRoute(rawHref: string): string | null {
  let source: URL
  try {
    source = new URL(rawHref, companionOrigin)
  } catch {
    return null
  }
  if (source.origin !== companionOrigin) return null
  const pathname = source.pathname.replace(/\/$/, '')
  if (!companionPaths.has(pathname)) return null
  return `${pathname}${source.search}${source.hash}`
}
