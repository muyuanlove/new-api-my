package dto

import kitdto "github.com/QuantumNous/new-api/relaykit/dto"

// Compatibility aliases for the fork's channel restriction integrations.
type ChannelSettings = kitdto.ChannelSettings
type ChannelOtherSettings = kitdto.ChannelOtherSettings
type ClientRestrictionMode = kitdto.ClientRestrictionMode

const (
	ClientRestrictionModeAllow = kitdto.ClientRestrictionModeAllow
	ClientRestrictionModeBlock = kitdto.ClientRestrictionModeBlock
)
