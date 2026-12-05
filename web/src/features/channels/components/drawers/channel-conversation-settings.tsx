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
import { useFormContext, useWatch } from 'react-hook-form'
import { useTranslation } from 'react-i18next'

import { MultiSelect } from '@/components/multi-select'
import {
  FormControl,
  FormDescription,
  FormField,
  FormItem,
  FormLabel,
  FormMessage,
} from '@/components/ui/form'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { Switch } from '@/components/ui/switch'

import type { ChannelFormValues } from '../../lib/channel-form'

const CLIENT_RESTRICTION_PRESET_OPTIONS = [
  { label: 'Claude Code', value: 'claude-code' },
  { label: 'Codex', value: 'codex-cli' },
  { label: 'Gemini CLI', value: 'gemini-cli' },
  { label: 'Factory CLI', value: 'factory-cli' },
]

export function ChannelConversationSettings(props: {
  isRoot: boolean
  disabled: boolean
}) {
  const { t } = useTranslation()
  const form = useFormContext<ChannelFormValues>()
  const clientRestrictionEnabled = useWatch({
    control: form.control,
    name: 'client_restriction_enabled',
  })
  const clients = useWatch({
    control: form.control,
    name: 'client_restriction_clients',
  })
  const claudeCodeRestrictionSelected = (clients || []).includes('claude-code')
  return (
    <fieldset
      disabled={props.disabled}
      className='space-y-4 disabled:opacity-60'
    >
      {props.isRoot && (
        <FormField
          control={form.control}
          name='conversation_log_enabled'
          render={({ field }) => (
            <FormItem className='flex items-center justify-between rounded-lg border p-4'>
              <div>
                <FormLabel>{t('Capture conversation data')}</FormLabel>
                <FormDescription>
                  {t(
                    'Store Responses and Messages request and response content in the dedicated log database.'
                  )}
                </FormDescription>
              </div>
              <FormControl>
                <Switch
                  disabled={props.disabled}
                  checked={field.value === true}
                  onCheckedChange={field.onChange}
                />
              </FormControl>
            </FormItem>
          )}
        />
      )}
      <div className='space-y-3 rounded-lg border p-4'>
        <h3 className='font-medium'>{t('Client Restriction')}</h3>
        <FormField
          control={form.control}
          name='client_restriction_enabled'
          render={({ field }) => (
            <FormItem className='flex items-center justify-between'>
              <div className='space-y-0.5'>
                <FormLabel>{t('Enable Client Restriction')}</FormLabel>
                <FormDescription>
                  {t(
                    'Restrict which clients (e.g. Claude Code) are allowed to use this channel'
                  )}
                </FormDescription>
              </div>
              <FormControl>
                <Switch
                  disabled={props.disabled}
                  checked={field.value}
                  onCheckedChange={field.onChange}
                />
              </FormControl>
            </FormItem>
          )}
        />
        {clientRestrictionEnabled && (
          <>
            <FormField
              control={form.control}
              name='client_restriction_mode'
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('Restriction Mode')}</FormLabel>
                  <Select
                    disabled={props.disabled}
                    items={[
                      {
                        value: 'allow',
                        label: t('Allowlist (only listed clients)'),
                      },
                      {
                        value: 'block',
                        label: t('Blocklist (listed clients denied)'),
                      },
                    ]}
                    value={field.value || 'allow'}
                    onValueChange={field.onChange}
                  >
                    <FormControl>
                      <SelectTrigger>
                        <SelectValue />
                      </SelectTrigger>
                    </FormControl>
                    <SelectContent>
                      <SelectItem value='allow'>
                        {t('Allowlist (only listed clients)')}
                      </SelectItem>
                      <SelectItem value='block'>
                        {t('Blocklist (listed clients denied)')}
                      </SelectItem>
                    </SelectContent>
                  </Select>
                  <FormMessage />
                </FormItem>
              )}
            />
            <FormField
              control={form.control}
              name='client_restriction_clients'
              render={({ field }) => (
                <FormItem>
                  <FormLabel>{t('Clients')}</FormLabel>
                  <FormControl>
                    <MultiSelect
                      disabled={props.disabled}
                      options={CLIENT_RESTRICTION_PRESET_OPTIONS}
                      selected={field.value || []}
                      onChange={field.onChange}
                      placeholder={t(
                        'Select clients or add custom User-Agent keywords'
                      )}
                    />
                  </FormControl>
                  <FormDescription>
                    {t(
                      'Preset clients are matched by request signals; custom entries match the User-Agent (supports * wildcard)'
                    )}
                  </FormDescription>
                  <FormMessage />
                </FormItem>
              )}
            />
            {claudeCodeRestrictionSelected && (
              <div className='space-y-3 rounded-md border border-dashed p-3'>
                <FormLabel className='text-muted-foreground text-xs font-medium'>
                  {t('Claude Code Anti-Spoofing')}
                </FormLabel>
                <FormField
                  control={form.control}
                  name='client_restriction_claude_code_require_strong'
                  render={({ field }) => (
                    <FormItem className='flex items-center justify-between'>
                      <div className='space-y-0.5'>
                        <FormLabel>{t('Require Strong Signal')}</FormLabel>
                        <FormDescription>
                          {t(
                            'Require a hard-to-forge signal (the Claude Code system prompt or the full x-stainless-* header suite). Strongly recommended; blocks header-only spoofing.'
                          )}
                        </FormDescription>
                      </div>
                      <FormControl>
                        <Switch
                          disabled={props.disabled}
                          checked={field.value !== false}
                          onCheckedChange={field.onChange}
                        />
                      </FormControl>
                    </FormItem>
                  )}
                />
                <FormField
                  control={form.control}
                  name='client_restriction_claude_code_min_score'
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('Detection Score Threshold')}</FormLabel>
                      <FormControl>
                        <Input
                          disabled={props.disabled}
                          type='number'
                          min={1}
                          max={13}
                          value={field.value ?? 4}
                          onChange={(e) => {
                            const v = Number(e.target.value)
                            field.onChange(Number.isFinite(v) ? v : 4)
                          }}
                        />
                      </FormControl>
                      <FormDescription>
                        {t(
                          'Weighted score required to be recognized as Claude Code (default 4, range 1-13). Higher = stricter. Signals: system prompt +4, x-stainless suite +3, valid anthropic-beta +2, metadata.user_id +2, UA +1, x-app +1.'
                        )}
                      </FormDescription>
                      <FormMessage />
                    </FormItem>
                  )}
                />
              </div>
            )}
          </>
        )}
      </div>
    </fieldset>
  )
}
