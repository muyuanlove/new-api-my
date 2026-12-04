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

import React, { useEffect, useState } from 'react';
import Banner from '@douyinfe/semi-ui/lib/es/banner';
import Button from '@douyinfe/semi-ui/lib/es/button';
import Space from '@douyinfe/semi-ui/lib/es/space';
import Spin from '@douyinfe/semi-ui/lib/es/spin';
import Typography from '@douyinfe/semi-ui/lib/es/typography';
import { ToastContainer } from 'react-toastify';
import { useTranslation } from 'react-i18next';
import { resolveAuthentication, clearAuthentication } from '@/lib/auth-session';
import { subscribeAuthSessionEvents } from '@/lib/auth-session-sync';
import { useAuthStore } from '@/stores/auth-store';
import { api } from '@/lib/http-client';
import { setStatusData } from './helpers/data';
const ConversationLog = React.lazy(() => import('./pages/ConversationLog'));
const ModelStatus = React.lazy(() => import('./pages/ModelStatus'));

// Only the fork-specific pages use this bundle. Login, account management and
// the rest of the console remain on the latest upstream frontend.
export default function CompanionApp() {
  const { t } = useTranslation();
  const publicPage =
    window.location.pathname.replace(/\/$/, '') === '/model-status';
  const embedded =
    window.location.pathname.replace(/\/$/, '') ===
    '/console/conversation-logs/content';
  const [access, setAccess] = useState('loading');
  useEffect(() => {
    let active = true;
    if (publicPage) {
      api
        .get('/api/status')
        .then((response) => {
          if (active && response.data.success)
            setStatusData(response.data.data);
        })
        .catch(() => {
          // The public status board can still show model health if site metadata fails.
        })
        .finally(() => {
          if (active) setAccess('public');
        });
      return () => {
        active = false;
      };
    }
    resolveAuthentication().then((outcome) => {
      if (!active) return;
      if (outcome.kind === 'authenticated') {
        setAccess(outcome.bundle.user.role === 100 ? 'root' : 'forbidden');
      } else {
        setAccess(outcome.kind === 'transient_error' ? 'error' : 'anonymous');
      }
    });
    const unsubscribe = useAuthStore.subscribe((state) => {
      if (!active) return;
      if (!state.auth.user && state.auth.bootstrapState === 'complete') {
        setAccess('anonymous');
      } else if (state.auth.user && state.auth.user.role !== 100) {
        setAccess('forbidden');
      }
    });
    const unsubscribeEvents = subscribeAuthSessionEvents(() => {
      clearAuthentication(false);
      window.location.reload();
    });
    return () => {
      active = false;
      unsubscribe();
      unsubscribeEvents();
    };
  }, [publicPage]);

  let content = <Spin spinning aria-label={t('Loading...')} />;
  if (access === 'public') content = <ModelStatus />;
  if (access === 'root') content = <ConversationLog />;
  if (access === 'forbidden')
    content = (
      <Banner
        icon={null}
        closeIcon={null}
        type='danger'
        description={t('No permission to perform this action')}
      />
    );
  if (access === 'anonymous')
    content = (
      <Button
        onClick={() =>
          (window.top || window).location.assign(
            '/sign-in?redirect=%2Fconsole%2Fconversation-logs',
          )
        }
      >
        {t('Sign In')}
      </Button>
    );
  if (access === 'error')
    content = (
      <Banner
        icon={null}
        closeIcon={null}
        type='danger'
        description={t('Request failed')}
      />
    );
  return (
    <main className='min-h-screen p-4 md:p-6'>
      {!embedded && (
        <header className='mb-4 flex flex-wrap items-center justify-between gap-3'>
          <Typography.Title heading={4}>New API</Typography.Title>
          <Space wrap>
            <Button
              onClick={() => window.location.assign('/dashboard/overview')}
            >
              {t('Dashboard')}
            </Button>
            <Button
              onClick={() =>
                window.location.assign('/console/conversation-logs')
              }
            >
              {t('会话日志')}
            </Button>
            <Button onClick={() => window.location.assign('/model-status')}>
              {t('模型状态')}
            </Button>
          </Space>
        </header>
      )}
      <React.Suspense fallback={<Spin spinning aria-label={t('Loading...')} />}>
        {content}
      </React.Suspense>
      <ToastContainer />
    </main>
  );
}
