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

import React, { useState } from 'react';
import { Banner, Button, Card, Spin, Typography } from '@douyinfe/semi-ui';
import { IconRefresh } from '@douyinfe/semi-icons';
import { useTranslation } from 'react-i18next';
import useDeliveryReport from './useDeliveryReport';
import DailyVolumes from './DailyVolumes';

const { Text, Title } = Typography;

export default function DailyStats({ active }) {
  const { t } = useTranslation();
  const [days, setDays] = useState(7);
  const { stats, setStats, failed, setFailed, loading, refresh } =
    useDeliveryReport(active, '/api/conversation_logs/daily_stats', days);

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
            onClick={refresh}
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
