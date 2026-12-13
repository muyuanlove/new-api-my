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
import { Banner, Button, Card, Spin, Typography } from '@douyinfe/semi-ui';
import { IconRefresh } from '@douyinfe/semi-icons';
import { useTranslation } from 'react-i18next';
import { API } from '../../helpers';
import DailyVolumes from './DailyVolumes';

const { Text, Title } = Typography;

export default function DailyStats({ active }) {
  const { t } = useTranslation();
  const [days, setDays] = useState(7);
  const [revision, setRevision] = useState(0);
  const [stats, setStats] = useState(null);
  const [loading, setLoading] = useState(false);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    const { signal } = controller;
    let pending = false;
    const load = async (background) => {
      if (pending || document.hidden) return;
      pending = true;
      if (!background) setLoading(true);
      try {
        const { data } = await API.get('/api/conversation_logs/daily_stats', {
          params: { days },
          signal,
          disableDuplicate: true,
          skipErrorHandler: true,
        });
        if (signal.aborted) return;
        if (!data.success || !data.data?.days?.length) {
          setFailed(true);
          return;
        }
        setStats(data.data);
        setFailed(false);
      } catch {
        if (!signal.aborted) setFailed(true);
      } finally {
        pending = false;
        if (!signal.aborted) setLoading(false);
      }
    };
    load(false);
    const refresh = () => load(true);
    const timer = window.setInterval(refresh, 60000);
    document.addEventListener('visibilitychange', refresh);
    return () => {
      controller.abort();
      window.clearInterval(timer);
      document.removeEventListener('visibilitychange', refresh);
    };
  }, [active, days, revision]);

  return (
    <section aria-label={t('Daily volumes')} className='mt-3 space-y-3'>
      <div className='flex flex-wrap items-center justify-between gap-2'>
        <div className='flex items-center gap-2'>
          <Title heading={5}>
            {stats
              ? t('Today · {{date}}', { date: stats.days[0].date })
              : t('Daily volumes')}
          </Title>
          <Text type='tertiary' size='small'>
            UTC+8
          </Text>
        </div>
        <div className='flex items-center gap-2'>
          {[7, 30].map((n) => (
            <Button
              key={n}
              aria-pressed={days === n}
              theme={days === n ? 'solid' : 'light'}
              onClick={() => {
                if (days === n) return;
                setStats(null);
                setFailed(false);
                setDays(n);
              }}
            >
              {t('Last {{days}} days', { days: n })}
            </Button>
          ))}
          <Button
            icon={<IconRefresh />}
            aria-label={t('Refresh')}
            loading={loading}
            onClick={() => setRevision((value) => value + 1)}
          >
            {t('Refresh')}
          </Button>
        </div>
      </div>
      {failed && (
        <Banner
          type='warning'
          closeIcon={null}
          description={t(
            'Could not update daily volumes. Refresh to try again.',
          )}
        />
      )}
      {!stats && loading && (
        <Card>
          <Spin size='large' />
        </Card>
      )}
      {stats && <DailyVolumes stats={stats} />}
    </section>
  );
}
