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

// Run after building both frontends:
// PLAYWRIGHT_MODULE=/absolute/path/to/playwright/index.mjs node --test classic/src/__tests__/companion-scroll.browser.mjs
// All APIs are intercepted; this test never uses real accounts or S3 credentials.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { dirname, extname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { after, before, test } from 'node:test';

const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE || 'playwright'
);
const web = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
let browser;
let server;
let origin;

before(async () => {
  server = createServer(async (req, res) => {
    const pathname = new URL(req.url, 'http://localhost').pathname;
    const classic =
      pathname.startsWith('/classic-assets/') ||
      pathname === '/console/conversation-logs/content';
    const root = resolve(web, classic ? 'classic/dist' : 'dist');
    const file = resolve(
      root,
      extname(pathname) ? `.${pathname}` : 'index.html',
    );
    if (!file.startsWith(`${root}/`)) {
      res.writeHead(404).end();
      return;
    }
    try {
      const body = await readFile(file);
      res.setHeader(
        'content-type',
        {
          '.html': 'text/html',
          '.js': 'application/javascript',
          '.css': 'text/css',
          '.woff2': 'font/woff2',
          '.png': 'image/png',
        }[extname(file)] || 'application/octet-stream',
      );
      res.end(body);
    } catch {
      res.writeHead(404).end();
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  origin = `http://127.0.0.1:${server.address().port}`;
  browser = await chromium.launch({ headless: true, args: ['--no-sandbox'] });
});
after(async () => {
  await browser?.close();
  await new Promise((resolve) => server.close(resolve));
});

async function openLogs(options) {
  const context = await browser.newContext({ locale: 'zh-CN', ...options });
  const page = await context.newPage();
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  // Disallow external network requests, including any accidental S3 call.
  await page.route('**/*', async (route) => {
    const url = new URL(route.request().url());
    if (url.origin !== origin) return route.abort();
    if (!url.pathname.startsWith('/api/')) return route.continue();
    if (url.pathname === '/api/user/auth/refresh') {
      const now = Math.floor(Date.now() / 1000);
      return route.fulfill({
        json: {
          success: true,
          data: {
            access_token: 'scroll-test-token',
            token_type: 'Bearer',
            access_expires_at: now + 600,
            user: { id: 42, username: 'scroll-test', role: 100 },
            session: {
              sid: 'scroll-test',
              current: true,
              login_method: 'password',
              ip: '127.0.0.1',
              user_agent: 'test',
              created_at: now,
              last_active_at: now,
              expires_at: now + 600,
            },
          },
        },
      });
    }
    assert.equal(
      route.request().method(),
      'GET',
      'scrolling must not mutate data',
    );
    let data = { items: [], total: 0 };
    if (url.pathname.endsWith('/summary')) {
      data = {
        summary: { record_count: 0, storage_bytes: 0 },
        settings: {},
        export_batch_size_bounds: { min: 100, max: 10000 },
      };
    }
    if (url.pathname === '/api/status') data = {};
    if (url.pathname === '/api/notice') data = '';
    if (url.pathname === '/api/setup') data = { status: true };
    if (
      url.pathname === '/api/option/model_pricing/issues' ||
      url.pathname === '/api/group/'
    ) {
      data = [];
    }
    if (url.pathname === '/api/channel/ops') data = {};
    await route.fulfill({ json: { success: true, data } });
  });
  await page.goto(`${origin}/console/conversation-logs`);
  const frame = page.frameLocator('iframe[title]');
  try {
    await frame.getByRole('button', { name: /刷新统计/ }).waitFor();
  } catch (error) {
    console.error(
      'Page did not load:',
      page.url(),
      errors,
      await page.locator('body').innerText(),
    );
    await context.close();
    throw error;
  }
  await frame.getByRole('tab', { name: /采集配置/ }).click();
  return { context, page, frame, errors };
}

for (const width of [1440, 768]) {
  test(`desktop wheel and keyboard reach bottom without moving sidebar at width ${
    width
  }`, async () => {
    const { context, page, frame, errors } = await openLogs({
      viewport: { width, height: 900 },
    });
    try {
      const sidebar = page
        .locator('a[href="/console/conversation-logs"]')
        .first();
      const before = await sidebar.boundingBox();
      const box = await page.locator('iframe').boundingBox();
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
      await page.mouse.wheel(0, 600);
      // Do not use scrollIntoView: it can scroll overflow:hidden documents and mask this bug.
      await frame.locator('body').evaluate(
        () =>
          new Promise((resolve, reject) => {
            const deadline = performance.now() + 3000;
            function check() {
              if (document.scrollingElement.scrollTop > 0) return resolve();
              if (performance.now() > deadline) {
                return reject(new Error('mouse wheel did not scroll'));
              }
              requestAnimationFrame(check);
            }
            check();
          }),
      );
      // Focus the iframe without triggering a control, then test native keyboard scrolling.
      await page.locator('iframe').focus();
      await page.keyboard.press('Control+End');
      const bottom = frame.getByRole('button', {
        name: '添加 S3 桶',
        exact: true,
      });
      await bottom.evaluate(
        (el) =>
          new Promise((resolve, reject) => {
            const deadline = performance.now() + 3000;
            function check() {
              const rect = el.getBoundingClientRect();
              if (rect.top >= 0 && rect.bottom <= innerHeight) {
                return resolve();
              }
              if (performance.now() > deadline) {
                return reject(
                  new Error(
                    'bottom control is clipped ' +
                      JSON.stringify({
                        top: rect.top,
                        bottom: rect.bottom,
                        innerHeight,
                        scrollY,
                        height: document.documentElement.scrollHeight,
                        active: document.activeElement?.tagName,
                      }),
                  ),
                );
              }
              requestAnimationFrame(check);
            }
            check();
          }),
      );
      assert.deepEqual(await sidebar.boundingBox(), before);
      assert.equal(await page.evaluate(() => scrollY), 0);
      assert.deepEqual(errors, []);
    } finally {
      await context.close();
    }
  });
}

test('phone swipe scrolls and resizing to desktop retains wheel scrolling', async () => {
  const { context, page, frame, errors } = await openLogs({
    viewport: { width: 390, height: 844 },
    isMobile: true,
    hasTouch: true,
  });
  try {
    const cdp = await context.newCDPSession(page);
    await cdp.send('Input.dispatchTouchEvent', {
      type: 'touchStart',
      touchPoints: [{ x: 200, y: 680 }],
    });
    for (const y of [580, 480, 380, 280, 180]) {
      await cdp.send('Input.dispatchTouchEvent', {
        type: 'touchMove',
        touchPoints: [{ x: 200, y }],
      });
    }
    await cdp.send('Input.dispatchTouchEvent', {
      type: 'touchEnd',
      touchPoints: [],
    });
    await frame.locator('body').evaluate(
      () =>
        new Promise((resolve, reject) => {
          const deadline = performance.now() + 3000;
          function check() {
            if (document.scrollingElement.scrollTop > 0) return resolve();
            if (performance.now() > deadline) {
              return reject(new Error('touch did not scroll'));
            }
            requestAnimationFrame(check);
          }
          check();
        }),
    );
    await page.setViewportSize({ width: 1200, height: 800 });
    await frame
      .locator('body')
      .evaluate(
        () =>
          new Promise((resolve) =>
            requestAnimationFrame(() => requestAnimationFrame(resolve)),
          ),
      );
    const old = await frame.locator('body').evaluate(() => window.scrollY);
    const box = await page.locator('iframe').boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
    await page.mouse.wheel(0, 100000);
    await frame.locator('body').evaluate(
      (_, old) =>
        new Promise((resolve, reject) => {
          const deadline = performance.now() + 3000;
          function check() {
            if (scrollY > old) return resolve();
            if (performance.now() > deadline) {
              return reject(
                new Error(
                  'resized page did not scroll to bottom ' +
                    JSON.stringify({
                      old,
                      scrollY,
                      innerHeight,
                      height: document.documentElement.scrollHeight,
                    }),
                ),
              );
            }
            requestAnimationFrame(check);
          }
          check();
        }),
      old,
    );
    assert.deepEqual(errors, []);
  } finally {
    await context.close();
  }
});
