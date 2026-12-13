package ingest

import (
	"errors"
	"net/url"
	"testing"
)

func TestRTSPSource(t *testing.T) {
	raw, err := RTSPSource("[2001:db8::1]", 554, "channel/%23?mode=1", "a@/?#", "b@?:#")
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal("invalid URL")
	}
	password, ok := u.User.Password()
	if !ok || password != "b@?:#" || u.User.Username() != "a@/?#" || u.Hostname() != "2001:db8::1" || u.Port() != "554" || u.EscapedPath() != "/channel/%23" || u.RawQuery != "mode=1" {
		t.Fatal("incorrect RTSP URL parts")
	}
	for _, tc := range []struct {
		addr, path string
		port       int
	}{
		{"rtsp://remote.test", "", 554}, {"remote.test@other.test", "", 554}, {"remote.test", "", 0}, {"remote.test", "a%ZZ", 554}, {"remote.test", "a#x", 554}, {"remote.test x", "", 554},
	} {
		if result, err := RTSPSource(tc.addr, tc.port, tc.path, "user", "password"); result != "" || !errors.Is(err, ErrInvalidRTSPSource) {
			t.Fatalf("accepted invalid source %#v", tc)
		}
	}
}
