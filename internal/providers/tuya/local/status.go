// Package local reads and controls a known Tuya 3.3 outlet through a caller-authorized,
// single-device exchange. It has no network or device discovery implementation.
package local

import (
	"context"
	"crypto/aes"
	"encoding/json"
	"errors"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

var (
	ErrMetadata    = errors.New("tuya local: invalid device metadata")
	ErrVersion     = errors.New("tuya local: unsupported protocol version")
	ErrScope       = errors.New("tuya local: missing or mismatched transport")
	ErrTransport   = errors.New("tuya local: status exchange failed")
	ErrStatus      = errors.New("tuya local: invalid status response")
	ErrUnconfirmed = errors.New("tuya local: write unconfirmed")
)

type Metadata struct {
	DeviceID string `json:"device_id"`
	IP       string `json:"ip"`
	LocalKey string `json:"local_key"`
	Version  string `json:"version"`
}

// Transport must be independently scoped to the authorized device, not built
// from untrusted metadata. Exchange must honor ctx and return one complete
// response (at most MaxFrameSize bytes) from a fresh, nonpersistent exchange.
// It must never replay a control request or serve a cached status response.
// Tuya 3.3's CRC detects corruption, not peer impersonation.
type Transport struct {
	DeviceID string
	IP       netip.Addr
	Exchange func(ctx context.Context, query []byte) ([]byte, error)
}

func validateScope(m Metadata, transport Transport) error {
	if m.Version != "" && m.Version != "3.3" {
		return ErrVersion
	}
	ip, err := netip.ParseAddr(m.IP)
	if err != nil || ip.Zone() != "" || !ip.Unmap().IsGlobalUnicast() || len(m.LocalKey) != 16 ||
		len(m.DeviceID) == 0 || len(m.DeviceID) > 64 ||
		strings.IndexFunc(m.DeviceID, func(r rune) bool { return r < '!' || r > '~' }) >= 0 {
		return ErrMetadata
	}
	if transport.Exchange == nil || transport.IP != ip || transport.DeviceID != m.DeviceID {
		return ErrScope
	}
	return nil
}

// ReadStatus returns only explicitly selected boolean DPS channels. With no
// selection it reads DPS 1, matching the Python OutletDevice status path.
// A missing or non-boolean requested channel fails the entire reading.
func ReadStatus(ctx context.Context, m Metadata, transport Transport, channels ...uint8) (map[uint8]bool, error) {
	if err := validateScope(m, transport); err != nil {
		return nil, err
	}
	if len(channels) == 0 {
		channels = []uint8{1}
	}
	selected := make(map[uint8]bool)
	for _, id := range channels {
		if _, exists := selected[id]; id == 0 || exists {
			return nil, ErrMetadata
		}
		selected[id] = false
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher([]byte(m.LocalKey))
	if err != nil {
		return nil, ErrMetadata
	}
	frame, err := transport.Exchange(ctx, statusQuery(block, m.DeviceID, time.Now().Unix()))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, ErrTransport
	}
	plain, ok := responsePayload(block, frame, dpQuery)
	if !ok {
		return nil, ErrStatus
	}
	return parseStatus(plain, selected)
}

func parseStatus(plain []byte, selected map[uint8]bool) (map[uint8]bool, error) {
	var status struct {
		DPS   map[string]json.RawMessage `json:"dps"`
		Error json.RawMessage            `json:"Error"`
		Err   json.RawMessage            `json:"Err"`
	}
	if json.Unmarshal(plain, &status) != nil || status.Error != nil || status.Err != nil {
		return nil, ErrStatus
	}
	for id := range selected {
		switch string(status.DPS[strconv.Itoa(int(id))]) {
		case "true":
			selected[id] = true
		case "false":
			selected[id] = false
		default:
			return nil, ErrStatus
		}
	}
	return selected, nil
}
