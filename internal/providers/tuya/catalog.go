package tuya

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

const (
	devicePageSize    = 50
	maxDevicePages    = 100
	maxDevices        = devicePageSize * maxDevicePages
	maxSwitchChannels = 128
)

var (
	catalogID            = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,255}$`)
	ErrIncompleteCatalog = errors.New("tuya: incomplete device catalog")
	ErrIncompleteStatus  = errors.New("tuya: incomplete switch status")
	ErrCommandRejected   = errors.New("tuya: cloud declined switch command")
)

// Device is a summary, deliberately excluding local keys and network details.
type Device struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Category    string `json:"category"`
	Online      bool   `json:"online"`
	ProductID   string `json:"product_id"`
	ProductName string `json:"product_name"`
	Sub         bool   `json:"sub"`
}

type listedDevice struct {
	Device
	UID *string `json:"uid"`
}

// ListUserDevices reads the entire catalog for a linked UID from trusted
// connection configuration. Never use a partial catalog to infer deletions.
// Tokens belong to the project; cursors and devices belong only to this call.
func (c *Client) ListUserDevices(ctx context.Context, uid string) ([]Device, error) {
	if !catalogID.MatchString(uid) {
		return nil, ErrInvalidRequest
	}
	path := "/v1.0/users/" + uid + "/devices"
	query := map[string]any{"page_size": devicePageSize}
	seen := make(map[string]bool)
	index := make(map[string]int)
	devices := make([]Device, 0)
	rows := 0
	for page := 0; page < maxDevicePages; page++ {
		raw, err := c.Do(ctx, http.MethodGet, path, query, nil)
		if err != nil {
			return nil, err
		}
		items, cursor, err := devicePage(raw)
		if err != nil {
			return nil, err
		}
		rows += len(items)
		if rows > maxDevices {
			return nil, ErrIncompleteCatalog
		}
		for _, d := range items {
			if !catalogID.MatchString(d.ID) || (d.UID != nil && *d.UID != uid) ||
				len(d.Name) > 512 || len(d.Category) > 128 || len(d.ProductID) > 256 || len(d.ProductName) > 512 {
				return nil, ErrInvalidResponse
			}
			// Overlapping pages: keep first position and latest summary.
			if i, ok := index[d.ID]; ok {
				devices[i] = d.Device
			} else {
				index[d.ID] = len(devices)
				devices = append(devices, d.Device)
			}
		}
		if cursor == "" {
			return devices, nil
		}
		if len(items) == 0 || seen[cursor] {
			return nil, ErrIncompleteCatalog
		}
		seen[cursor] = true
		query["last_row_key"] = cursor
	}
	return nil, ErrIncompleteCatalog
}

func devicePage(raw json.RawMessage) ([]listedDevice, string, error) {
	var page struct {
		Devices []listedDevice `json:"devices"`
		Cursor  string         `json:"last_row_key"`
		More    *bool          `json:"has_more"`
	}
	if len(raw) > 0 && raw[0] == '[' {
		if json.Unmarshal(raw, &page.Devices) != nil {
			return nil, "", ErrInvalidResponse
		}
	} else if json.Unmarshal(raw, &page) != nil || page.Devices == nil {
		return nil, "", ErrInvalidResponse
	}
	if page.More != nil {
		if !*page.More {
			return page.Devices, "", nil
		}
		if page.Cursor == "" {
			return nil, "", ErrIncompleteCatalog
		}
	}
	if len(page.Cursor) > maxFieldBytes || !validQueryText(page.Cursor) || strings.TrimSpace(page.Cursor) != page.Cursor {
		return nil, "", ErrInvalidResponse
	}
	return page.Devices, page.Cursor, nil
}

// SwitchChannel.On is nil when no boolean observation was returned.
type SwitchChannel struct {
	Code, Name string
	On         *bool
}

// SwitchDevice describes a synthetic master and its ordered children. On is
// true if any child is on, false if all are off, and nil otherwise. Preserve
// existing rows on SpecificationError and unknown states on StatusError.
type SwitchDevice struct {
	Device
	Channels           []SwitchChannel
	On                 *bool
	SpecificationError error
	StatusError        error
}

// SetSwitchChannel sends one absolute boolean command. The caller must authorize
// the device and channel against trusted inventory for this connection, not
// construct device from user input. A nil error confirms cloud acceptance only;
// it does not change observed state. Reconcile ambiguous failures before retrying.
func (c *Client) SetSwitchChannel(ctx context.Context, device SwitchDevice, code string, on bool) error {
	if !catalogID.MatchString(device.ID) || (device.Category != "kg" && device.Category != "cz") ||
		device.SpecificationError != nil || len(device.Channels) > maxSwitchChannels || !ValidSwitchChannel(code) {
		return ErrInvalidRequest
	}
	for _, channel := range device.Channels {
		if channel.Code != code {
			continue
		}
		ctx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()
		result, err := c.request(ctx, Request{
			Method: http.MethodPost,
			Path:   "/v1.0/devices/" + device.ID + "/commands",
			Body:   Object{{"commands", []any{Object{{"code", code}, {"value", on}}}}},
		}, false)
		if err != nil {
			return err
		}
		switch string(result) {
		case "true":
			return nil
		case "false":
			return ErrCommandRejected
		default:
			return ErrInvalidResponse
		}
	}
	return ErrInvalidRequest
}

// DiscoverSwitches only reads details for supported devices from a complete
// user catalog. Successful specifications without switch channels are omitted.
// Per-device failures are reported on the affected device, not as omissions.
// Pass a context deadline to bound the entire scan in addition to Do's timeout.
func (c *Client) DiscoverSwitches(ctx context.Context, uid string) ([]SwitchDevice, error) {
	devices, err := c.ListUserDevices(ctx, uid)
	if err != nil {
		return nil, err
	}
	var switches []SwitchDevice
	for _, d := range devices {
		if d.Category != "kg" && d.Category != "cz" {
			continue
		}
		s := SwitchDevice{Device: d}
		path := "/v1.0/devices/" + d.ID
		s.Channels, s.SpecificationError = c.switchChannels(ctx, path, d.Name)
		if s.SpecificationError == nil {
			if len(s.Channels) == 0 {
				continue
			}
			s.On, s.StatusError = c.switchStatus(ctx, path, s.Channels)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switches = append(switches, s)
	}
	return switches, nil
}

func (c *Client) switchChannels(ctx context.Context, path, name string) ([]SwitchChannel, error) {
	raw, err := c.Do(ctx, http.MethodGet, path+"/specifications", nil, nil)
	if err != nil {
		return nil, err
	}
	var spec struct {
		Functions []struct{ Code, Type string } `json:"functions"`
	}
	if json.Unmarshal(raw, &spec) != nil || spec.Functions == nil {
		return nil, ErrInvalidResponse
	}
	var channels []SwitchChannel
	seen := make(map[string]bool)
	for _, f := range spec.Functions {
		if f.Code == "" {
			return nil, ErrInvalidResponse
		}
		if f.Type != "Boolean" || !switchChannel.MatchString(f.Code) || seen[f.Code] {
			continue
		}
		if len(f.Code) > 128 || len(channels) >= maxSwitchChannels {
			return nil, ErrInvalidResponse
		}
		seen[f.Code] = true
		channels = append(channels, SwitchChannel{Code: f.Code, Name: name})
	}
	if len(channels) > 1 {
		for i := range channels {
			channels[i].Name += " — " + strconv.Itoa(i+1)
		}
	}
	return channels, nil
}

func (c *Client) switchStatus(ctx context.Context, path string, channels []SwitchChannel) (*bool, error) {
	raw, err := c.Do(ctx, http.MethodGet, path+"/status", nil, nil)
	if err != nil {
		return nil, err
	}
	var items []struct {
		Code  string          `json:"code"`
		Value json.RawMessage `json:"value"`
	}
	if json.Unmarshal(raw, &items) != nil || items == nil {
		return nil, ErrInvalidResponse
	}
	values := make(map[string]bool)
	for _, item := range items {
		if item.Code == "" {
			return nil, ErrInvalidResponse
		}
		switch string(item.Value) {
		case "true", "false":
			values[item.Code] = string(item.Value) == "true"
		}
	}
	on := false
	for i, ch := range channels {
		v, ok := values[ch.Code]
		if !ok {
			err = ErrIncompleteStatus
			continue
		}
		channels[i].On = &v
		on = on || v
	}
	if !on && err != nil {
		return nil, err
	}
	return &on, err
}
