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
import { useTranslation } from 'react-i18next'

import { Main } from '@/components/layout/components/main'

export function ConversationLogs() {
  const { t } = useTranslation()

  // Keep the existing storage UI and its styles isolated while the parent
  // authenticated layout owns navigation. The content route never serves this shell.
  return (
    <Main id='content'>
      {/* This is trusted first-party UI, not user-provided HTML. It needs the
          same-origin session client and JSONL downloads, so it is not sandboxed. */}
      {/* eslint-disable-next-line react/iframe-missing-sandbox -- Trusted same-origin application, isolated for React/CSS compatibility only. */}
      <iframe
        src='/console/conversation-logs/content'
        title={t('Conversation Logs')}
        className='min-h-0 w-full flex-1 border-0'
      />
    </Main>
  )
}
