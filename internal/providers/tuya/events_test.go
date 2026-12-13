package tuya

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDecodeEvent(t *testing.T) {
	// OpenSSL AES-128-ECB, synthetic key 0123456789abcdef.
	const data = `{"data":"2AtyO6sFvJJ4/StoBatQuVreMs7yMr9vr+xkkq2jrCMr44dDwl09AzfGAL90YkY3VBEHvz7otoyN7L+bhGXkAkPg3smLROjwviIo8u8ipv0="}`
	now := time.Unix(160, 0)
	source := EventSource{"test", "fixture-0123456789abcdef-extra", "eu", "sample"}
	want := Report{"Dev", map[string]Observation{"switch_1": {false, 140}}}
	for _, endpoint := range []string{"cn", "eu", "us", "in", "openapi.tuyaeu.com"} {
		source.Endpoint = endpoint
		got, err := source.DecodeEvent([]byte(data), now)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: %v %v", endpoint, got, err)
		}
	}
	for _, raw := range []string{"", `{}`, `{"data":"!!"}`, `{"data":"YQ=="}`, strings.Replace(data, "ipv0", "AAAA", 1), strings.Repeat("x", maxResponseBytes+1)} {
		if _, err := source.DecodeEvent([]byte(raw), now); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("malformed envelope error = %v", err)
		}
	}
	for _, endpoint := range []string{"sg", "eu-w", "us-e", "EU", "openapi.tuyaeu.com.invalid"} {
		source.Endpoint = endpoint
		if _, err := source.DecodeEvent([]byte(data), now); err != ErrInvalidEvent {
			t.Fatalf("accepted %s", endpoint)
		}
	}
	source.Endpoint = "eu"
	for _, secret := range []string{"short", "fixture-0123456789abcdeg-extra"} {
		source.AccessSecret = secret
		if _, err := source.DecodeEvent([]byte(data), now); err != ErrInvalidEvent {
			t.Fatal("accepted invalid secret")
		}
	}
}

func TestParseReport(t *testing.T) {
	now := time.Unix(200, 0)
	report, err := parseReport([]byte(`{"devId":"Dev","commands":[{"code":"switch_4","value":true,"t":120000}],"status":[
 null,42,{"code":"switch_1","value":false,"t":135012},{"code":"switch_1","value":true,"t":135011},
 {"code":"switch_2","value":true,"t":132001},{"code":"switch_3","value":"true","t":132001},
 {"code":"switch_4","value":1,"t":132001},{"code":"switch","value":true,"t":132001},
 {"code":"switch_usb1","value":true,"t":132001},{"code":"switch_5","value":true},
 {"code":"switch_6","value":true,"t":200001},{"code":"switch_7","value":true,"t":-1},
 {"code":"SWITCH_1","value":true,"t":100001},{"code":"switch_8","value":null,"t":120000}
 ]}`), now)
	if err != nil || !reflect.DeepEqual(report, Report{"Dev", map[string]Observation{"switch_1": {false, 135}, "switch_2": {true, 132}}}) {
		t.Fatalf("%v %v", report, err)
	}
	got, err := parseReport([]byte(`{"devId":"Dev","bizCode":"online","status":[{"code":"switch_1","value":true,"t":120000}]}`), now)
	if err != nil || len(got.Channels) != 0 {
		t.Fatal("lifecycle event became state")
	}
	for _, raw := range []string{`null`, `{"devId":"","status":[]}`, `{"DevID":"Dev","status":[]}`, `{"devId":"Dev","status":{}}`, `{"devId":"Dev","commands":[]}`} {
		if _, err := parseReport([]byte(raw), now); err != ErrInvalidEvent {
			t.Fatal("accepted invalid report")
		}
	}
}
