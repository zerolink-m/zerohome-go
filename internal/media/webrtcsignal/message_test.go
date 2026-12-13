package webrtcsignal

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
)

func ptr[T any](v T) *T { return &v }

func TestPinnedFixtures(t *testing.T) {
	data, err := os.ReadFile("testdata/messages.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]json.RawMessage
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	const line = "1 1 UDP 1 192.0.2.1 4321 typ host"
	end := Message{Type: ICECandidate}
	want := map[string]Message{
		"offer":          {Type: Offer, SDP: "v=0\r\ns=ZeroHome test offer\r\n"},
		"answer":         {Type: Answer, SDP: "v=0\r\ns=ZeroHome test answer\r\n"},
		"candidate":      {Type: ICECandidate, Candidate: &Candidate{Line: "candidate:" + line, SDPMid: ptr("0"), SDPMLineIndex: ptr(uint64(0)), UsernameFragment: ptr("test")}},
		"index_only":     {Type: ICECandidate, Candidate: &Candidate{Line: line, SDPMLineIndex: ptr(uint64(0))}},
		"mid_only":       {Type: ICECandidate, Candidate: &Candidate{Line: "candidate:" + line, SDPMid: ptr("0")}},
		"end_null":       end,
		"end_omitted":    end,
		"end_empty_line": end,
		"error":          {Type: Error, ErrorText: "SDP отсутствует"},
	}
	canonical := map[string]string{
		"index_only": `{"type":"ice_candidate","candidate":{"candidate":"` + line + `","sdpMLineIndex":0}}`,
		"mid_only":   `{"type":"ice_candidate","candidate":{"candidate":"candidate:` + line + `","sdpMid":"0"}}`,
	}
	for name, expected := range want {
		t.Run(name, func(t *testing.T) {
			payload := fixtures[name]
			m, err := Decode(payload)
			if err != nil || !reflect.DeepEqual(m, expected) {
				t.Fatalf("Decode(%s) = %#v, %v; want %#v", payload, m, err, expected)
			}
			encoded, err := Encode(expected)
			wantWire := string(payload)
			if expected == end {
				wantWire = string(fixtures["end_null"])
			} else if s, ok := canonical[name]; ok {
				wantWire = s
			}
			if err != nil || string(encoded) != wantWire {
				t.Fatalf("Encode = %s, %v; want %s", encoded, err, wantWire)
			}
		})
	}
}

func TestDecodeInvalid(t *testing.T) {
	for _, wire := range []string{
		``, `[]`, `null`, `{}`, `{"type":null}`, `{"Type":"offer","sdp":"v=0"}`,
		`{"type":"ping"}`, `{"type":"answer"}`, `{"type":"answer","sdp":""}`,
		`{"type":"answer","sdp":[]}`, `{"type":"offer","sdp":null}`, `{"type":"error","message":false}`,
		`{"type":"offer","sdp":"v=0"} {}`, `{"type":"offer","sdp":"v=0",}`,
		`{"type":"offer","sdp":"\x00"}`, "{\"type\":\"offer\",\"sdp\":\"\xff\"}",
		`{"type":"offer","type":"answer","sdp":"v=0"}`,
		`{"type":"ice_candidate","candidate":""}`, `{"type":"ice_candidate","candidate":{}}`,
		`{"type":"ice_candidate","candidate":{"candidate":null,"sdpMLineIndex":0}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMid":null,"sdpMLineIndex":null}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMid":0}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMid":"0","sdpMLineIndex":true}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMLineIndex":-1}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMLineIndex":0.0}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMLineIndex":18446744073709551616}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMLineIndex":0,"usernameFragment":1}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","candidate":""}}`,
	} {
		if m, err := Decode([]byte(wire)); !errors.Is(err, ErrInvalidMessage) || m != (Message{}) {
			t.Errorf("Decode(%q) = %#v, %v; want invalid message", wire, m, err)
		}
	}
}

func TestDecodeCompatibleShapes(t *testing.T) {
	for _, wire := range []string{
		` {"type":"offer","sdp":"","extra":[{"type":12}]} `,
		`{"type":"error","message":""}`,
		`{"type":"ice_candidate","candidate":{"candidate":"opaque","sdpMid":"","extra":true}}`,
		`{"type":"ice_candidate","candidate":{"candidate":"","sdpMLineIndex":false}}`,
	} {
		if _, err := Decode([]byte(wire)); err != nil {
			t.Errorf("Decode(%q) = %v", wire, err)
		}
	}
}

func TestEncodeInvalid(t *testing.T) {
	for _, m := range []Message{
		{}, {Type: Answer}, {Type: Offer, SDP: "\xff"}, {Type: Answer, SDP: "v=0", ErrorText: "wrong field"},
		{Type: Error, Candidate: &Candidate{}}, {Type: ICECandidate, SDP: "wrong field"},
		{Type: ICECandidate, Candidate: &Candidate{Line: "opaque"}},
		{Type: ICECandidate, Candidate: &Candidate{SDPMid: ptr("0")}},
	} {
		if b, err := Encode(m); !errors.Is(err, ErrInvalidMessage) || b != nil {
			t.Errorf("Encode(%#v) = %q, %v; want invalid message", m, b, err)
		}
	}
}

func TestLimits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  string
		msg    func(string) Message
		prefix string
		suffix string
	}{
		{"SDP bytes", strings.Repeat("é", MaxSDPBytes/2), func(s string) Message { return Message{Type: Answer, SDP: s} }, `{"type":"answer","sdp":"`, `"}`},
		{"error bytes", strings.Repeat("é", MaxErrorBytes/2), func(s string) Message { return Message{Type: Error, ErrorText: s} }, `{"type":"error","message":"`, `"}`},
		{"candidate runes", strings.Repeat("é", MaxCandidateRunes), func(s string) Message {
			return Message{Type: ICECandidate, Candidate: &Candidate{Line: s, SDPMid: ptr("0")}}
		}, `{"type":"ice_candidate","candidate":{"candidate":"`, `","sdpMid":"0"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Encode(tc.msg(tc.value)); err != nil {
				t.Fatalf("Encode at limit: %v", err)
			}
			if _, err := Decode([]byte(tc.prefix + tc.value + tc.suffix)); err != nil {
				t.Fatalf("Decode at limit: %v", err)
			}
			if _, err := Encode(tc.msg(tc.value + "a")); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("Encode past limit: %v", err)
			}
			if _, err := Decode([]byte(tc.prefix + tc.value + "a" + tc.suffix)); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("Decode past limit: %v", err)
			}
		})
	}
	const wire = `{"type":"ice_candidate"}`
	max := wire + strings.Repeat(" ", MaxMessageBytes-len(wire))
	if _, err := Decode([]byte(max)); err != nil {
		t.Fatalf("Decode max JSON size: %v", err)
	}
	if _, err := Decode([]byte(max + " ")); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Decode over JSON limit: %v", err)
	}
	// Escaping can make a legal decoded field too large for the encoded envelope.
	if _, err := Encode(Message{Type: Offer, SDP: strings.Repeat("\n", MaxSDPBytes)}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Encode over JSON limit: %v", err)
	}
}
