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
import { cleanup, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useForm } from 'react-hook-form'
import { afterEach, expect, test } from 'vitest'

import { Form } from '@/components/ui/form'

import {
  CHANNEL_FORM_DEFAULT_VALUES,
  channelFormSchema,
  transformChannelToFormDefaults,
  transformFormDataToCreatePayload,
  type ChannelFormValues,
} from '../../lib/channel-form'
import { channelSchema } from '../../types'
import { ChannelConversationSettings } from '../drawers/channel-conversation-settings'

function SettingsFixture(props: { isRoot: boolean; disabled?: boolean }) {
  const form = useForm<ChannelFormValues>({
    defaultValues: CHANNEL_FORM_DEFAULT_VALUES,
  })
  return (
    <Form {...form}>
      <ChannelConversationSettings
        isRoot={props.isRoot}
        disabled={props.disabled === true}
      />
    </Form>
  )
}
afterEach(cleanup)

test('root can enable capture while non-root operators cannot see the capture control', async () => {
  const view = render(<SettingsFixture isRoot={false} />)
  expect(
    screen.queryByRole('switch', { name: 'Capture conversation data' })
  ).not.toBeInTheDocument()
  view.rerender(<SettingsFixture isRoot />)
  const capture = screen.getByRole('switch', {
    name: 'Capture conversation data',
  })
  expect(capture).not.toBeChecked()
  await userEvent.click(capture)
  expect(capture).toBeChecked()
})

test('locked sensitive settings cannot change the capture switch', async () => {
  render(<SettingsFixture isRoot disabled />)
  const capture = screen.getByRole('switch', {
    name: 'Capture conversation data',
  })
  expect(capture).toHaveAttribute('aria-disabled', 'true')
  await userEvent.click(capture)
  expect(capture).not.toBeChecked()
})

test('enabling client restrictions exposes client selection and mode', async () => {
  render(<SettingsFixture isRoot />)
  expect(screen.queryByText('Restriction Mode')).not.toBeInTheDocument()
  await userEvent.click(
    screen.getByRole('switch', { name: 'Enable Client Restriction' })
  )
  expect(screen.getByText('Restriction Mode')).toBeVisible()
  expect(screen.getByText('Clients')).toBeVisible()
})

test('capture and anti-spoofing settings survive create/load roundtrip without losing upstream settings', () => {
  const form = channelFormSchema.parse({
    ...CHANNEL_FORM_DEFAULT_VALUES,
    name: 'Captured Claude',
    type: 14,
    key: 'test-key',
    models: 'claude-sonnet',
    conversation_log_enabled: true,
    client_restriction_enabled: true,
    client_restriction_clients: ['claude-code', 'codex-cli', 'claude-code'],
    client_restriction_mode: 'allow',
    client_restriction_claude_code_min_score: 7,
    client_restriction_claude_code_require_strong: true,
    settings: '{"custom_option":true}',
  })
  const payload = transformFormDataToCreatePayload(form).channel
  expect(JSON.parse(payload.settings ?? '{}')).toMatchObject({
    conversation_log_enabled: true,
    client_restriction_enabled: true,
    client_restriction_clients: ['claude-code', 'codex-cli'],
    client_restriction_claude_code_min_score: 7,
    custom_option: true,
  })
  const channel = channelSchema.parse({
    ...payload,
    other: '',
    remark: '',
    id: 7,
    created_time: 1,
    test_time: 0,
    response_time: 0,
    balance_updated_time: 0,
  })
  expect(transformChannelToFormDefaults(channel)).toMatchObject({
    conversation_log_enabled: true,
    client_restriction_enabled: true,
    client_restriction_claude_code_min_score: 7,
  })
  const disabled = transformFormDataToCreatePayload({
    ...form,
    conversation_log_enabled: false,
    client_restriction_enabled: false,
    settings: payload.settings,
  }).channel
  const settings = JSON.parse(disabled.settings ?? '{}')
  expect(settings.conversation_log_enabled).toBe(false)
  expect(settings).not.toHaveProperty('client_restriction_enabled')
  expect(settings.custom_option).toBe(true)
})
