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

import { afterAll, beforeAll, vi } from 'vitest';
import i18next from 'i18next';
import { initReactI18next } from 'react-i18next';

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
