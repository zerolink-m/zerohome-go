package local

import (
	"context"
	"crypto/aes"
	"errors"
	"time"
)

// WriteBool sends at most one CONTROL for a caller-authorized boolean DPS.
// The caller must authorize the channel and value independently of metadata.
// Success requires a valid acknowledgement and a matching fresh ReadStatus.
// After dispatch all errors match ErrUnconfirmed via errors.Is: the device
// may have acted. Reconcile with a read; never automatically retry the write.
func WriteBool(ctx context.Context, m Metadata, transport Transport, channel uint8, value bool) error {
	if err := validateScope(m, transport); err != nil {
		return err
	}
	if channel == 0 {
		return ErrMetadata
	}
	block, err := aes.NewCipher([]byte(m.LocalKey))
	if err != nil {
		return ErrMetadata
	}
	req := controlRequest(block, m.DeviceID, time.Now().Unix(), channel, value)
	if err := ctx.Err(); err != nil {
		return err
	}
	frame, err := transport.Exchange(ctx, req)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return errors.Join(ErrUnconfirmed, ctxErr)
	}
	if err != nil {
		return ErrUnconfirmed
	}
	plain, ok := responsePayload(block, frame, control)
	if !ok {
		return ErrUnconfirmed
	}
	// Accept an empty ACK or an encrypted DPS echo, never as confirmation.
	if plain != nil {
		echo, err := parseStatus(plain, map[uint8]bool{channel: false})
		if err != nil || echo[channel] != value {
			return ErrUnconfirmed
		}
	}
	status, err := ReadStatus(ctx, m, transport, channel)
	if err != nil {
		return errors.Join(ErrUnconfirmed, err)
	}
	if status[channel] != value {
		return ErrUnconfirmed
	}
	return nil
}
