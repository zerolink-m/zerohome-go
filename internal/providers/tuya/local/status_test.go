package local

import (
	"bytes"
	"context"
	"crypto/aes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"net/netip"
	"strings"
	"testing"
)

// Synthetic independent vectors: OpenSSL aes-128-ecb, zlib CRC32.
// Reply plaintext: {"dps":{"1":false,"2":true,"18":22}}
const (
	queryHex = "000055aa000000010000000a00000058bcf925c7ff8a6ede460136d0de317f08fd1d071a395a8ddfc5317a181930aee14838ce59cf3db3f992b63cfe6bf4f4ebe30d791261ffb70bdce2fdf88bb8e2d51c3f619ae0e9de03ddc6f43b536af11dcc5eb2330000aa55"
	replyHex = "000055aa000000010000000a0000003c00000000f24799fe0fff17cc9f964a40989b0d28f8c7f6557761be4dda1ad04f05c2166c70c32cfa4202f6b6a6aa0b39cabfa009129f40fc0000aa55"
)

func fixture() (Metadata, Transport) {
	m := Metadata{"fixture", "192.0.2.1", "0123456789abcdef", "3.3"}
	return m, Transport{m.DeviceID, netip.MustParseAddr(m.IP), func(context.Context, []byte) ([]byte, error) {
		return hex.DecodeString(replyHex)
	}}
}

func TestStatus(t *testing.T) {
	m, tr := fixture()
	block, _ := aes.NewCipher([]byte(m.LocalKey))
	if hex.EncodeToString(statusQuery(block, m.DeviceID, 1700000000)) != queryHex {
		t.Fatal("unexpected query frame")
	}
	ctx := t.Context()
	calls := 0
	tr.Exchange = func(c context.Context, req []byte) ([]byte, error) {
		calls++
		if c != ctx || binary.BigEndian.Uint32(req[8:]) != 10 {
			t.Fatal("unexpected exchange")
		}
		return hex.DecodeString(replyHex)
	}
	got, err := ReadStatus(ctx, m, tr, 2, 1)
	if err != nil || !maps.Equal(got, map[uint8]bool{1: false, 2: true}) || calls != 1 {
		t.Fatalf("got %v, %v; calls %d", got, err, calls)
	}
	m.Version = ""
	got, err = ReadStatus(ctx, m, tr)
	if err != nil || !maps.Equal(got, map[uint8]bool{1: false}) {
		t.Fatalf("default: %v, %v", got, err)
	}
	for _, id := range []uint8{3, 18} {
		if got, err := ReadStatus(ctx, m, tr, 2, id); err != ErrStatus || got != nil {
			t.Fatalf("partial status: %v %v", got, err)
		}
	}
}

func TestRejectBeforeExchange(t *testing.T) {
	m, tr := fixture()
	tr.Exchange = func(context.Context, []byte) ([]byte, error) { t.Fatal("unexpected exchange"); return nil, nil }
	for _, tc := range []struct {
		field, value string
		want         error
	}{
		{"device", "other", ErrScope}, {"device", "", ErrMetadata}, {"ip", "192.0.2.2", ErrScope}, {"ip", "host.invalid", ErrMetadata}, {"ip", "255.255.255.255", ErrMetadata}, {"key", "short", ErrMetadata}, {"version", "3.4", ErrVersion},
	} {
		bad := m
		switch tc.field {
		case "device":
			bad.DeviceID = tc.value
		case "ip":
			bad.IP = tc.value
		case "key":
			bad.LocalKey = tc.value
		case "version":
			bad.Version = tc.value
		}
		if err := WriteBool(t.Context(), bad, tr, 1, true); err != tc.want {
			t.Errorf("write %s: %v", tc.field, err)
		}
		if _, err := ReadStatus(t.Context(), bad, tr); err != tc.want {
			t.Errorf("%s: %v", tc.field, err)
		}
	}
	for _, ids := range [][]uint8{{0}, {2, 2}} {
		if _, err := ReadStatus(t.Context(), m, tr, ids...); err != ErrMetadata {
			t.Error(err)
		}
	}
	if _, err := ReadStatus(t.Context(), m, Transport{}); err != ErrScope {
		t.Error(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ReadStatus(ctx, m, tr); err != context.Canceled {
		t.Error(err)
	}
	if err := WriteBool(ctx, m, tr, 1, true); err != context.Canceled {
		t.Error(err)
	}
	if err := WriteBool(t.Context(), m, tr, 0, true); err != ErrMetadata {
		t.Error(err)
	}
	if err := WriteBool(t.Context(), m, Transport{}, 1, true); err != ErrScope {
		t.Error(err)
	}
}

func checksum(p []byte) {
	binary.BigEndian.PutUint32(p[len(p)-8:], crc32.ChecksumIEEE(p[:len(p)-8]))
}

func TestReplyValidation(t *testing.T) {
	m, tr := fixture()
	base, _ := hex.DecodeString(replyHex)
	var frame []byte
	tr.Exchange = func(context.Context, []byte) ([]byte, error) { return frame, nil }
	check := func() {
		t.Helper()
		if got, err := ReadStatus(t.Context(), m, tr); err != ErrStatus || got != nil {
			t.Fatalf("accepted invalid status: %v %v", got, err)
		}
	}
	for i := range base {
		frame = base[:i]
		check()
	}
	frame = make([]byte, MaxFrameSize+1)
	check()
	for _, i := range []int{0, 7, 11, 15, 19, 20, len(base) - 9, len(base) - 1} {
		frame = bytes.Clone(base)
		frame[i] ^= 1
		if i != 20 {
			checksum(frame)
		}
		check()
	}
	frame = append(bytes.Clone(base[:20]), []byte("3.3")...)
	frame = append(frame, make([]byte, 12)...)
	frame = append(frame, base[20:]...)
	frame[15] += 15
	checksum(frame)
	if _, err := ReadStatus(t.Context(), m, tr); err != nil {
		t.Fatal(err)
	}
	frame[22] = '4'
	checksum(frame)
	check()
}

func TestWriteBool(t *testing.T) {
	ack, _ := hex.DecodeString("000055aa00000001000000070000000c00000000000000000000aa55")
	checksum(ack)
	status, _ := hex.DecodeString(replyHex)
	echo := bytes.Clone(status)
	echo[11] = 7
	checksum(echo)
	badCRC := bytes.Clone(ack)
	badCRC[20] ^= 1
	rejected := bytes.Clone(ack)
	rejected[19] = 1
	checksum(rejected)
	for _, tc := range []struct {
		name      string
		id        uint8
		value     bool
		ack       []byte
		calls     int
		confirmed bool
	}{
		{"off", 1, false, ack, 2, true},
		{"on", 2, true, echo, 2, true},
		{"mismatch", 1, true, ack, 2, false},
		{"missing", 3, false, ack, 2, false},
		{"nonboolean", 18, false, ack, 2, false},
		{"lost ack", 2, true, nil, 1, false},
		{"bad crc", 2, true, badCRC, 1, false},
		{"rejected", 2, true, rejected, 1, false},
		{"wrong command", 2, true, status, 1, false},
		{"write error", 2, true, ack, 1, false},
		{"cancel", 2, true, ack, 1, false},
		{"read error", 2, true, echo, 2, false},
		{"repeated echo", 2, true, echo, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, tr := fixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			tr.Exchange = func(c context.Context, req []byte) ([]byte, error) {
				calls++
				if c != ctx || calls > tc.calls {
					t.Fatal("unexpected exchange")
				}
				if calls == 1 {
					checkControl(t, req, m, tc.id, tc.value)
					if tc.name == "cancel" {
						cancel()
					}
					if tc.name == "write error" {
						return nil, errors.New(m.LocalKey)
					}
					return tc.ack, nil
				}
				if binary.BigEndian.Uint32(req[8:]) != 10 {
					t.Fatal("expected fresh query")
				}
				if tc.name == "read error" {
					return nil, errors.New(m.LocalKey)
				}
				if tc.name == "repeated echo" {
					return echo, nil
				}
				return status, nil
			}
			err := WriteBool(ctx, m, tr, tc.id, tc.value)
			if calls != tc.calls || (err == nil) != tc.confirmed {
				t.Fatalf("calls %d, error %v", calls, err)
			}
			if err != nil && (!errors.Is(err, ErrUnconfirmed) || strings.Contains(err.Error(), m.LocalKey)) {
				t.Fatal("unsafe write error")
			}
			if tc.name == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}

func checkControl(t *testing.T, req []byte, m Metadata, id uint8, value bool) {
	t.Helper()
	be := binary.BigEndian
	end := len(req) - 8
	if be.Uint32(req) != 0x55aa || be.Uint32(req[4:]) != 1 || be.Uint32(req[8:]) != 7 ||
		int(be.Uint32(req[12:])) != len(req)-16 || string(req[16:31]) != "3.3"+strings.Repeat("\x00", 12) ||
		be.Uint32(req[end:]) != crc32.ChecksumIEEE(req[:end]) || be.Uint32(req[end+4:]) != 0xaa55 {
		t.Fatal("invalid CONTROL frame")
	}
	block, _ := aes.NewCipher([]byte(m.LocalKey))
	data := bytes.Clone(req[31:end])
	for i := 0; i < len(data); i += 16 {
		block.Decrypt(data[i:], data[i:])
	}
	pad := int(data[len(data)-1])
	if pad < 1 || pad > 16 || !bytes.Equal(data[len(data)-pad:], bytes.Repeat([]byte{byte(pad)}, pad)) {
		t.Fatal("bad padding")
	}
	var body map[string]json.RawMessage
	if json.Unmarshal(data[:len(data)-pad], &body) != nil || len(body) != 4 || string(body["devId"]) != `"fixture"` ||
		string(body["uid"]) != `"fixture"` || len(body["t"]) < 3 || body["t"][0] != '"' ||
		string(body["dps"]) != fmt.Sprintf(`{"%d":%t}`, id, value) {
		t.Fatal("wrong CONTROL body")
	}
}

func TestExchangeErrors(t *testing.T) {
	m, tr := fixture()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.Exchange = func(context.Context, []byte) ([]byte, error) { return nil, errors.New(m.LocalKey) }
	if _, err := ReadStatus(ctx, m, tr); err != ErrTransport {
		t.Fatal("raw transport error exposed")
	}
	tr.Exchange = func(context.Context, []byte) ([]byte, error) { cancel(); return hex.DecodeString(replyHex) }
	if _, err := ReadStatus(ctx, m, tr); err != context.Canceled {
		t.Error(err)
	}
}
