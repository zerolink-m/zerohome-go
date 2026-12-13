package tuya

import (
	"crypto/aes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrInvalidEvent = errors.New("tuya: invalid event or event source")
var switchChannel = regexp.MustCompile(`^switch_[0-9]+$`)

// EventSource is trusted subscription configuration, never taken from the event.
// A developer account may serve multiple linked Tuya users.
type EventSource struct {
	AccessID, AccessSecret, Endpoint, TuyaUID string
}

type Observation struct {
	On bool
	At int64 // Unix seconds, matching switches.state_updated_at
}

type Report struct {
	DeviceID string
	Channels map[string]Observation
}

func eventRegion(endpoint string) string {
	for _, region := range []string{"cn", "us", "eu", "in"} {
		origin, _ := cloudOrigin(region)
		if endpoint == region || endpoint == strings.TrimPrefix(origin, "https://") {
			return region
		}
	}
	return ""
}

// Matches checks the current locked connection, including credential rotation.
func (s EventSource) Matches(meta map[string]any) bool {
	return s.TuyaUID != "" && meta["tuya_uid"] == s.TuyaUID && s.MatchesProject(meta)
}

// MatchesCredentials checks the authenticated, decrypted connection record.
func (s EventSource) MatchesCredentials(credentials map[string]string) bool {
	return s.TuyaUID != "" && credentials["tuya_uid"] == s.TuyaUID &&
		s.matchesProject(credentials["access_id"], credentials["access_secret"], credentials["endpoint"])
}

// MatchesProject checks the credentials copied onto legacy switch rows.
func (s EventSource) MatchesProject(meta map[string]any) bool {
	endpoint, _ := meta["endpoint"].(string)
	return s.matchesProject(meta["access_id"], meta["access_secret"], endpoint)
}

func (s EventSource) matchesProject(id, secret any, endpoint string) bool {
	return s.AccessID != "" && s.AccessSecret != "" && eventRegion(s.Endpoint) != "" &&
		id == s.AccessID && secret == s.AccessSecret && eventRegion(endpoint) == eventRegion(s.Endpoint)
}

// ValidSwitchChannel applies the same channel constraints as catalog discovery.
func ValidSwitchChannel(code string) bool {
	return len(code) <= 128 && switchChannel.MatchString(code)
}

// DecodeEvent accepts only envelopes from an already authenticated subscription.
// Tuya's AES-ECB format does not authenticate the sender. Never expose this as
// a webhook. Invalid inputs return a single error without provider data.
func (s EventSource) DecodeEvent(raw []byte, received time.Time) (Report, error) {
	if len(raw) > maxResponseBytes || received.Unix() <= 0 || eventRegion(s.Endpoint) == "" ||
		s.AccessID == "" || s.TuyaUID == "" || len(s.AccessSecret) > maxFieldBytes || !utf8.ValidString(s.AccessSecret) {
		return Report{}, ErrInvalidEvent
	}
	var envelope map[string]json.RawMessage
	var data string
	if json.Unmarshal(raw, &envelope) != nil || json.Unmarshal(envelope["data"], &data) != nil {
		return Report{}, ErrInvalidEvent
	}
	buf, err := base64.StdEncoding.Strict().DecodeString(data)
	if err != nil || len(buf) == 0 || len(buf)%aes.BlockSize != 0 {
		return Report{}, ErrInvalidEvent
	}
	// Python slices characters before encoding the AES-128 key as UTF-8.
	secret := []rune(s.AccessSecret)
	if len(secret) < 24 {
		return Report{}, ErrInvalidEvent
	}
	key := []byte(string(secret[8:24]))
	if len(key) != 16 {
		return Report{}, ErrInvalidEvent
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return Report{}, ErrInvalidEvent
	}
	for i := 0; i < len(buf); i += aes.BlockSize {
		block.Decrypt(buf[i:], buf[i:])
	}
	pad := int(buf[len(buf)-1])
	if pad < 1 || pad > aes.BlockSize {
		return Report{}, ErrInvalidEvent
	}
	for _, b := range buf[len(buf)-pad:] {
		if int(b) != pad {
			return Report{}, ErrInvalidEvent
		}
	}
	return parseReport(buf[:len(buf)-pad], received)
}

func parseReport(raw []byte, received time.Time) (Report, error) {
	var body map[string]json.RawMessage
	var id string
	if !utf8.Valid(raw) || json.Unmarshal(raw, &body) != nil || json.Unmarshal(body["devId"], &id) != nil || id == "" || len(id) > 255 || strings.TrimSpace(id) != id || strings.ContainsRune(id, 0) {
		return Report{}, ErrInvalidEvent
	}
	if body["bizCode"] != nil {
		return Report{}, nil
	}
	var status []json.RawMessage
	if json.Unmarshal(body["status"], &status) != nil || status == nil || len(status) > 1024 {
		return Report{}, ErrInvalidEvent
	}
	report := Report{DeviceID: id, Channels: make(map[string]Observation)}
	times := make(map[string]int64)
	for _, item := range status {
		var dp map[string]json.RawMessage
		var code string
		if json.Unmarshal(item, &dp) != nil || json.Unmarshal(dp["code"], &code) != nil || !ValidSwitchChannel(code) {
			continue
		}
		value := string(dp["value"])
		if value != "true" && value != "false" {
			continue
		}
		// Without provider time redelivery could look newer than a later report.
		var ms int64
		if json.Unmarshal(dp["t"], &ms) != nil || ms < 1000 || ms > received.UnixMilli() {
			continue
		}
		if ms >= times[code] {
			times[code] = ms
			report.Channels[code] = Observation{On: value == "true", At: ms / 1000}
		}
	}
	return report, nil
}
