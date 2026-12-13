// Package webrtcsignal encodes and decodes the JSON payloads for ZeroHome's
// camera WebRTC WebSocket. The wire contract is pinned to Python revision
// 2d9667fa5862e34a8cf7240a017bc40a61cc5a61: app/routers/cams/webrtc.py,
// app/core/websocket_docs.py, and the ICE handling in
// app/services/webrtc_manager/session.py.
//
// This is a message codec only. It does not interpret SDP or candidate-line
// syntax, implement WebSocket framing, or enforce direction or session state.
package webrtcsignal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

const (
	// MaxMessageBytes bounds the entire JSON payload, including unknown fields
	// and whitespace. A transport must apply its own limit before buffering.
	MaxMessageBytes = 128 * 1024
	MaxSDPBytes     = 64 * 1024
	MaxErrorBytes   = 4 * 1024
	// MaxCandidateRunes is the pinned Python limit on the candidate string.
	MaxCandidateRunes = 2048
)

var (
	ErrInvalidMessage = errors.New("invalid WebRTC signaling message")
	ErrLimitExceeded  = errors.New("WebRTC signaling limit exceeded")
)

type Type string

const (
	Offer        Type = "offer"         // server to client
	Answer       Type = "answer"        // client to server
	ICECandidate Type = "ice_candidate" // client to server
	Error        Type = "error"         // server to client
)

// Message holds the payload for Type. Only Offer and Answer use SDP, only
// Error uses ErrorText, and only ICECandidate uses Candidate. For ICECandidate
// a nil Candidate means end-of-candidates.
type Message struct {
	Type      Type
	SDP       string
	Candidate *Candidate
	ErrorText string
}

// Candidate is a nonempty browser ICE candidate. Pointers distinguish absent
// (or null) metadata from present zero values. At least one of SDPMid and
// SDPMLineIndex must be present. The line index is a nonnegative uint64.
type Candidate struct {
	Line             string  `json:"candidate"`
	SDPMid           *string `json:"sdpMid,omitempty"`
	SDPMLineIndex    *uint64 `json:"sdpMLineIndex,omitempty"`
	UsernameFragment *string `json:"usernameFragment,omitempty"`
}

// Decode parses one complete UTF-8 JSON object. Unknown fields are ignored;
// duplicate keys in the envelope or candidate object are rejected. Missing
// candidate, null candidate, and an object with candidate:"" all decode to the
// same end-of-candidates marker (the empty object's metadata is ignored).
func Decode(payload []byte) (Message, error) {
	if len(payload) > MaxMessageBytes {
		return Message{}, limit("JSON payload")
	}
	if !utf8.Valid(payload) {
		return Message{}, invalid("JSON must be UTF-8")
	}
	fields, err := object(payload)
	if err != nil {
		return Message{}, err
	}
	var m Message
	if !readField(fields["type"], &m.Type) {
		return Message{}, invalid("type must be a string")
	}
	switch m.Type {
	case Offer, Answer:
		if !readField(fields["sdp"], &m.SDP) {
			return Message{}, invalid("sdp must be a string")
		}
	case Error:
		if !readField(fields["message"], &m.ErrorText) {
			return Message{}, invalid("message must be a string")
		}
	case ICECandidate:
		m.Candidate, err = decodeCandidate(fields["candidate"])
		if err != nil {
			return Message{}, err
		}
	}
	if err := m.validate(); err != nil {
		return Message{}, err
	}
	return m, nil
}

func decodeCandidate(raw json.RawMessage) (*Candidate, error) {
	if raw == nil || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	fields, err := object(raw)
	if err != nil {
		return nil, err
	}
	var c Candidate
	if !readField(fields["candidate"], &c.Line) {
		return nil, invalid("candidate line must be a string")
	}
	if c.Line == "" {
		return nil, nil
	}
	if !readOptional(fields["sdpMid"], &c.SDPMid) ||
		!readOptional(fields["sdpMLineIndex"], &c.SDPMLineIndex) ||
		!readOptional(fields["usernameFragment"], &c.UsernameFragment) {
		return nil, invalid("invalid ICE candidate metadata")
	}
	return &c, nil
}

func readField[T any](raw json.RawMessage, dst *T) bool {
	return raw != nil && !bytes.Equal(raw, []byte("null")) && json.Unmarshal(raw, dst) == nil
}

func readOptional[T any](raw json.RawMessage, dst **T) bool {
	return raw == nil || json.Unmarshal(raw, dst) == nil
}

func object(payload []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(payload))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return nil, invalid("expected a JSON object")
	}
	fields := make(map[string]json.RawMessage)
	for d.More() {
		tok, err := d.Token()
		key, ok := tok.(string)
		if err != nil || !ok {
			return nil, invalid("expected an object key")
		}
		if _, exists := fields[key]; exists {
			return nil, invalid("duplicate object key")
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return nil, invalid("malformed object value")
		}
		fields[key] = raw
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') {
		return nil, invalid("malformed JSON object")
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, invalid("extra data after JSON object")
	}
	return fields, nil
}

// Encode serializes a message using the pinned field names. End-of-candidates
// is always encoded as an explicit null candidate.
func Encode(m Message) ([]byte, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	var wire any
	switch m.Type {
	case Offer, Answer:
		wire = struct {
			Type Type   `json:"type"`
			SDP  string `json:"sdp"`
		}{m.Type, m.SDP}
	case ICECandidate:
		wire = struct {
			Type      Type       `json:"type"`
			Candidate *Candidate `json:"candidate"`
		}{m.Type, m.Candidate}
	case Error:
		wire = struct {
			Type    Type   `json:"type"`
			Message string `json:"message"`
		}{m.Type, m.ErrorText}
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return nil, invalid("could not encode JSON payload")
	}
	if len(payload) > MaxMessageBytes {
		return nil, limit("JSON payload")
	}
	return payload, nil
}

func (m Message) validate() error {
	if (m.Type != ICECandidate && m.Candidate != nil) ||
		(m.Type != Error && m.ErrorText != "") ||
		(m.Type != Offer && m.Type != Answer && m.SDP != "") {
		return invalid("payload does not match message type")
	}
	switch m.Type {
	case Offer, Answer:
		if m.Type == Answer && m.SDP == "" {
			return invalid("answer SDP is empty")
		}
		return checkText(m.SDP, MaxSDPBytes, "SDP")
	case Error:
		return checkText(m.ErrorText, MaxErrorBytes, "error text")
	case ICECandidate:
		c := m.Candidate
		if c == nil {
			return nil
		}
		if c.Line == "" || (c.SDPMid == nil && c.SDPMLineIndex == nil) {
			return invalid("nonempty candidate line and media locator required")
		}
		if err := checkText(c.Line, MaxCandidateRunes*utf8.UTFMax, "candidate line"); err != nil {
			return err
		}
		if utf8.RuneCountInString(c.Line) > MaxCandidateRunes {
			return limit("candidate line")
		}
		for _, s := range []*string{c.SDPMid, c.UsernameFragment} {
			if s != nil {
				if err := checkText(*s, MaxMessageBytes, "candidate metadata"); err != nil {
					return err
				}
			}
		}
		return nil
	default:
		return invalid("unsupported message type")
	}
}

func checkText(s string, maxBytes int, field string) error {
	if len(s) > maxBytes {
		return limit(field)
	}
	if !utf8.ValidString(s) {
		return invalid("text must be UTF-8")
	}
	return nil
}

func invalid(reason string) error { return fmt.Errorf("%w: %s", ErrInvalidMessage, reason) }
func limit(field string) error    { return fmt.Errorf("%w: %s", ErrLimitExceeded, field) }
