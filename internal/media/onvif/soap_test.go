package onvif

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestFaultMapping(t *testing.T) {
	for _, tc := range []struct {
		name, soap, payload string
		status              int
		want                ErrorCode
	}{
		{"final 401", soap12, `not XML`, 401, ErrAuthRejected},
		{"final 403", soap11, moveAck, 403, ErrAuthRejected},
		{"plain HTTP error", soap12, `not authorized`, 500, ErrUnavailable},
		{"SOAP 1.1 reason", soap11, `<e:Fault><faultcode>e:Client</faultcode><faultstring>Sender NOT AUTHORIZED: SYNTHETIC_PRIVATE_TEXT</faultstring></e:Fault>`, 500, ErrAuthRejected},
		{"SOAP 1.2 reason", soap12, `<e:Fault><e:Reason><e:Text xml:lang="en">Device LOCKED: SYNTHETIC_PRIVATE_TEXT</e:Text></e:Reason></e:Fault>`, 200, ErrAuthRejected},
		{"SOAP 1.2 nested subcode", soap12, `<e:Fault xmlns:f="http://www.onvif.org/ver10/error"><e:Code><e:Value>e:Sender</e:Value><e:Subcode><e:Value>f:Action</e:Value><e:Subcode><e:Value>f:NotAuthorized</e:Value></e:Subcode></e:Subcode></e:Code></e:Fault>`, 400, ErrAuthRejected},
		{"SOAP 1.2 generic fault", soap12, `<e:Fault><e:Reason><e:Text>Failed: SYNTHETIC_PRIVATE_TEXT</e:Text></e:Reason><e:Detail>wrong password</e:Detail></e:Fault>`, 500, ErrUnavailable},
		{"fault timeout is not local deadline", soap12, `<e:Fault><e:Reason><e:Text>request timeout</e:Text></e:Reason></e:Fault>`, 408, ErrUnavailable},
		{"wrong fault namespace", soap12, `<p:Fault><e:Reason><e:Text>not authorized</e:Text></e:Reason></p:Fault>`, 500, ErrUnavailable},
		{"not a SOAP reason", soap12, `<e:Fault><e:Reason><t:Text>not authorized</t:Text></e:Reason></e:Fault>`, 500, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := fixture(tc.soap, "", tc.payload)
			_, statusErr := ParseGetStatusResponse(tc.status, body)
			_, profilesErr := ParseGetProfilesResponse(tc.status, body)
			moveErr := ParseAbsoluteMoveResponse(tc.status, body)
			for _, err := range []error{statusErr, profilesErr, moveErr} {
				if !errors.Is(err, tc.want) || strings.Contains(fmt.Sprint(err), "SYNTHETIC_PRIVATE_TEXT") {
					t.Errorf("got %v, want code %s with no raw details", err, string(tc.want))
				}
			}
		})
	}
}

func TestSOAPEnvelope(t *testing.T) {
	body := fixture(soap12, `<e:Header><t:Extension><e:Fault/></t:Extension></e:Header>`, moveAck)
	if err := ParseAbsoluteMoveResponse(200, append([]byte("\xef\xbb\xbf"+`<?xml version="1.0" encoding="UTF-8"?>`), body...)); err != nil {
		t.Fatal(err)
	}
	valid := string(fixture(soap12, "", moveAck))
	for name, body := range map[string]string{
		"missing body":      strings.Replace(valid, `<e:Body>`+moveAck+`</e:Body>`, "", 1),
		"duplicate body":    strings.Replace(valid, `</e:Body>`, `</e:Body><e:Body/>`, 1),
		"duplicate header":  string(fixture(soap12, `<e:Header/><e:Header/>`, moveAck)),
		"wrong SOAP URI":    string(fixture("urn:wrong", "", moveAck)),
		"wrong body URI":    strings.Replace(valid, `e:Body`, `t:Body`, 2),
		"wrong operation":   string(fixture(soap12, "", `<p:GetStatusResponse/>`)),
		"wrong payload URI": string(fixture(soap12, "", `<t:AbsoluteMoveResponse/>`)),
		"multiple payloads": string(fixture(soap12, "", moveAck+`<e:Fault/>`)),
		"nested operation":  string(fixture(soap12, "", `<t:Wrapper>`+moveAck+`</t:Wrapper>`)),
		"empty body":        string(fixture(soap12, "", "")),
		"trailing text":     valid + "extra",
		"second root":       valid + "<other/>",
		"truncated":         valid[:len(valid)-1],
		"directive":         `<!DOCTYPE Envelope>` + valid,
		"undefined entity":  string(fixture(soap12, "", moveAck+`&synthetic;`)),
		"processing instr":  `<?fixture synthetic?>` + valid,
		"duplicate xmlns":   strings.Replace(valid, `xmlns:e=`, `xmlns:e="urn:wrong" xmlns:e=`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			if err := ParseAbsoluteMoveResponse(200, []byte(body)); !errors.Is(err, errMalformed) {
				t.Errorf("got %v, want malformed SOAP error", err)
			}
		})
	}
}

func TestSOAPLimitsIncludeIgnoredContent(t *testing.T) {
	valid := string(fixture(soap12, "", moveAck))
	atLimit := valid + strings.Repeat(" ", MaxResponseBytes-len(valid))
	if err := ParseAbsoluteMoveResponse(200, []byte(atLimit)); err != nil {
		t.Fatal(err)
	}
	tests := map[string][]byte{
		"bytes":    []byte(atLimit + " "),
		"depth":    fixture(soap12, `<e:Header>`+strings.Repeat(`<t:X>`, maxDepth)+strings.Repeat(`</t:X>`, maxDepth)+`</e:Header>`, moveAck),
		"elements": fixture(soap12, `<e:Header>`+strings.Repeat(`<t:X/>`, maxElements)+`</e:Header>`, moveAck),
	}
	var attrs strings.Builder
	for i := 0; i <= maxAttributes; i++ {
		fmt.Fprintf(&attrs, ` a%d="v"`, i)
	}
	tests["attributes"] = fixture(soap12, `<e:Header`+attrs.String()+`/>`, moveAck)
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			if err := ParseAbsoluteMoveResponse(200, body); !errors.Is(err, errLimit) || !errors.Is(err, ErrUnavailable) {
				t.Errorf("got %v, want SOAP response limit error", err)
			}
		})
	}
}
