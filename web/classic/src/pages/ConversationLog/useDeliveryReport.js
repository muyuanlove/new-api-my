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

import { useEffect, useState } from 'react';
import { API } from '../../helpers';

export default function useDeliveryReport(active, url, days) {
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
        const { data } = await API.get(url, {
          params: days ? { days } : undefined,
          signal,
          disableDuplicate: true,
          skipErrorHandler: true,
        });
        if (signal.aborted) return;
        if (!data.success || !data.data || (days && !data.data.days?.length)) {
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
  }, [active, days, revision, url]);

  return {
    stats,
    setStats,
    failed,
    setFailed,
    loading,
    refresh: () => setRevision((value) => value + 1),
  };
}
