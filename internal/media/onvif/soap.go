package onvif

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
)

const (
	soap11 = "http://schemas.xmlsoap.org/soap/envelope/"
	soap12 = "http://www.w3.org/2003/05/soap-envelope"

	// MaxResponseBytes limits the entire SOAP document, including headers.
	MaxResponseBytes = 256 << 10
	maxDepth         = 32
	maxElements      = 4096
	maxAttributes    = 32
)

// ErrorCode is a stable application error code from the pinned Python service.
// Error messages never contain input XML, fault text, or transport details.
type ErrorCode string

const (
	ErrBadRequest       ErrorCode = "059"
	ErrUnavailable      ErrorCode = "363"
	ErrPTZNotConfigured ErrorCode = "388"
	ErrAuthRejected     ErrorCode = "401"
	ErrTimeout          ErrorCode = "402" // Caller-side ONVIF deadline, not a SOAP/HTTP timeout.
)

func (e ErrorCode) Error() string {
	switch e {
	case ErrBadRequest:
		return "invalid ONVIF request"
	case ErrPTZNotConfigured:
		return "ONVIF PTZ is not configured"
	case ErrAuthRejected:
		return "camera rejected ONVIF authentication or locked the account"
	case ErrTimeout:
		return "camera did not respond before the ONVIF deadline"
	default:
		return "ONVIF camera response unavailable"
	}
}

var (
	errMalformed = fmt.Errorf("%w: malformed SOAP response", ErrUnavailable)
	errLimit     = fmt.Errorf("%w: SOAP response exceeds parser limits", ErrUnavailable)
)

type element struct {
	name     xml.Name
	attrs    []xml.Attr
	children []*element
	text     []byte // Direct character data only.
}

func (e *element) is(space, local string) bool {
	return e.name == (xml.Name{Space: space, Local: local})
}

// child retrieves a direct, optional singleton field. A field in the wrong
// namespace is malformed, not missing (which could silently produce zeros).
func (e *element) child(space, local string) (*element, error) {
	var found *element
	for _, c := range e.children {
		if c.name.Local != local {
			continue
		}
		if c.name.Space != space || found != nil {
			return nil, errMalformed
		}
		found = c
	}
	return found, nil
}

func (e *element) attr(local string) (string, bool) {
	for _, attr := range e.attrs {
		if attr.Name == (xml.Name{Local: local}) {
			return attr.Value, true
		}
	}
	return "", false
}

func (e *element) hasText() bool {
	return len(bytes.Trim(e.text, " \t\r\n")) != 0
}

func document(body []byte) (*element, error) {
	if len(body) > MaxResponseBytes {
		return nil, errLimit
	}
	d := xml.NewDecoder(bytes.NewReader(bytes.TrimPrefix(body, []byte("\xef\xbb\xbf"))))
	var root *element
	var stack []*element
	count := 0
	for {
		offset := d.InputOffset()
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			if root == nil || len(stack) != 0 {
				return nil, errMalformed
			}
			return root, nil
		}
		if err != nil {
			return nil, errMalformed // Do not wrap decoder errors (they may quote input).
		}
		switch t := tok.(type) {
		case xml.StartElement:
			count++
			if len(stack) >= maxDepth || count > maxElements || len(t.Attr) > maxAttributes {
				return nil, errLimit
			}
			seen := make(map[xml.Name]struct{}, len(t.Attr))
			for _, attr := range t.Attr {
				// A named prefix cannot bind to the empty namespace in XML 1.0.
				if attr.Name.Space == "xmlns" && attr.Value == "" {
					return nil, errMalformed
				}
				if _, ok := seen[attr.Name]; ok {
					return nil, errMalformed
				}
				seen[attr.Name] = struct{}{}
			}
			e := &element{name: t.Name, attrs: t.Attr}
			if len(stack) > 0 {
				parent := stack[len(stack)-1]
				parent.children = append(parent.children, e)
			} else if root == nil {
				root = e
			} else {
				return nil, errMalformed
			}
			stack = append(stack, e)
		case xml.EndElement:
			stack = stack[:len(stack)-1] // Token checks matching start/end tags.
		case xml.CharData:
			if len(stack) == 0 {
				if len(bytes.Trim(t, " \t\r\n")) != 0 {
					return nil, errMalformed
				}
			} else {
				e := stack[len(stack)-1]
				e.text = append(e.text, t...)
			}
		case xml.Directive:
			return nil, errMalformed // No DTDs or custom entities.
		case xml.ProcInst:
			if offset != 0 || t.Target != "xml" {
				return nil, errMalformed
			}
		}
	}
}

func response(statusCode int, body []byte, space, local string) (*element, error) {
	if statusCode == 401 || statusCode == 403 {
		return nil, ErrAuthRejected // Only a final status is meaningful here.
	}
	root, err := document(body)
	if err != nil {
		return nil, err
	}
	soap := root.name.Space
	if (soap != soap11 && soap != soap12) || !root.is(soap, "Envelope") || root.hasText() {
		return nil, errMalformed
	}
	children := root.children
	if len(children) > 0 && children[0].is(soap, "Header") {
		children = children[1:]
	}
	if len(children) != 1 || !children[0].is(soap, "Body") || children[0].hasText() || len(children[0].children) != 1 {
		return nil, errMalformed
	}
	payload := children[0].children[0]
	if payload.is(soap, "Fault") {
		return nil, mapFault(soap, payload)
	}
	if statusCode != 0 && statusCode != 200 {
		return nil, ErrUnavailable
	}
	if !payload.is(space, local) || payload.hasText() {
		return nil, errMalformed
	}
	return payload, nil
}

var authMarkers = [...]string{
	"authorization", "not authorized", "notauthorized", "unauthorized", "locked",
	"wrong username", "wrong password", "authentication",
}

func authText(e *element, code bool) bool {
	if len(e.children) != 0 {
		return false
	}
	text := strings.ToLower(string(e.text))
	if code {
		// Prefixes in QName-valued fault codes are not part of the code.
		if _, local, ok := strings.Cut(text, ":"); ok {
			text = local
		}
	}
	for _, marker := range authMarkers {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func mapFault(soap string, fault *element) error {
	if soap == soap11 {
		for _, c := range fault.children {
			if (c.is("", "faultcode") && authText(c, true)) || (c.is("", "faultstring") && authText(c, false)) {
				return ErrAuthRejected
			}
		}
	} else {
		for _, c := range fault.children {
			if c.is(soap, "Reason") {
				for _, text := range c.children {
					if text.is(soap, "Text") && authText(text, false) {
						return ErrAuthRejected
					}
				}
			} else if c.is(soap, "Code") && authCode(c) {
				return ErrAuthRejected
			}
		}
	}
	return ErrUnavailable
}

func authCode(code *element) bool {
	for _, c := range code.children {
		if (c.is(soap12, "Value") && authText(c, true)) || (c.is(soap12, "Subcode") && authCode(c)) {
			return true
		}
	}
	return false
}
