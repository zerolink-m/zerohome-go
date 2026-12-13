package webrtcsdp

import (
	"strings"
	"testing"
)

func TestIsPrivateAddress(t *testing.T) {
	for _, tc := range []struct {
		private bool
		addrs   []string
	}{
		{true, []string{
			"0.12.0.1", "10.255.255.255", "100.64.0.1", "100.127.255.255", "127.9.9.9",
			"169.254.1.1", "172.16.0.1", "172.31.255.255", "192.168.8.100", "::", "::1",
			"fc00::1", "fdff::1", " fe80::1%fixture ", "febf::1", "2001:db8::1%fixture",
			"::ffff:10.1.2.3", "::ffff:100.64.0.1", "box.local", "", "192.000.2.1", "192.0.2.1%fixture",
		}},
		{false, []string{
			"192.0.2.1", "198.51.100.1", "203.0.113.1", "2001:db8::1", "::ffff:192.0.2.1",
			"100.63.255.255", "100.128.0.1", "172.15.255.255", "172.32.0.1", "fec0::1",
		}},
	} {
		for _, addr := range tc.addrs {
			if got := IsPrivateAddress(addr); got != tc.private {
				t.Errorf("IsPrivateAddress(%q) = %t; want %t", addr, got, tc.private)
			}
		}
	}
}

func TestSanitizePrivateAddresses(t *testing.T) {
	const transport = "a=ice-ufrag:fixture\r\n" +
		"a=ice-pwd:fixturePassword0123456789\r\n" +
		"a=fingerprint:sha-256 00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF\r\n" +
		"a=setup:actpass\r\na=rtcp-mux\r\na=rtpmap:97 H264/90000\r\na=fmtp:97 packetization-mode=1\r\n"
	const input = "v=0\n" +
		"o=- 10 20 IN\tIP6 fd00::a\n" +
		"s=-\nt=0 0\na=group:BUNDLE video audio\n" +
		"m=video\t40000  UDP/TLS/RTP/SAVPF 97\n" +
		"c=IN IP4 192.168.8.100\n" +
		"a=rtcp:9 IN IP4 100.64.1.2\n" +
		"a=candidate:f1 1 udp 2130706431 192.168.8.100 40000 typ host\n" +
		"a=candidate:f2 1 udp 2130706431 fd00::5 40002 typ host\n" +
		"a=candidate:f3 1 udp 2130706431 ::ffff:172.16.0.9 40003 typ host\n" +
		"a=candidate:f4 1 udp 1 fe80::1%fixture 40005 typ host\n" +
		"a=candidate:f5 1 udp 1 fixture.local 40006 typ host\n" +
		"a=candidate:f6 1 udp 1694498815 2001:db8::5 40007 typ srflx raddr 192.168.8.100 rport 40000 generation 0\n" +
		"a=candidate:f7 1 TCP 16777215 198.51.100.9 50000 typ relay raddr 192.0.2.2 rport 50001 tcptype passive\n" +
		"a=remote-candidates:1 10.1.2.3 50000\n" +
		"a=end-of-candidates\n" + transport +
		"m=audio 41000 UDP/TLS/RTP/SAVPF 111\r\n" +
		"c=IN IP6 ::1\r\n" +
		"a=candidate:f8 1 udp 2130706431 100.64.3.3 41000 typ host\r\n" +
		"a=end-of-candidates\r\n"
	const want = "v=0\r\n" +
		"o=- 10 20 IN IP4 0.0.0.0\r\n" +
		"s=-\r\nt=0 0\r\na=group:BUNDLE video audio\r\n" +
		"m=video\t40007  UDP/TLS/RTP/SAVPF 97\r\n" +
		"c=IN IP6 2001:db8::5\r\n" +
		"a=rtcp:9 IN IP4 0.0.0.0\r\n" +
		"a=candidate:f6 1 udp 1694498815 2001:db8::5 40007 typ srflx raddr 0.0.0.0 rport 0 generation 0\r\n" +
		"a=candidate:f7 1 TCP 16777215 198.51.100.9 50000 typ relay raddr 192.0.2.2 rport 50001 tcptype passive\r\n" +
		"a=end-of-candidates\r\n" + transport +
		"m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n" +
		"c=IN IP4 0.0.0.0\r\n" +
		"a=end-of-candidates\r\n"
	assertSDP(t, Sanitize(input, Options{HidePrivate: true}), want)
	assertSDP(t, Sanitize(want, Options{HidePrivate: true}), want)
}

func TestSanitizePinnedCandidate(t *testing.T) {
	const input = "m=video 54545 UDP/TLS/RTP/SAVPF 97\n" +
		"c=IN IP4 10.0.0.1\n" +
		"a=candidate:f1 1 UDP 2130706431 10.0.0.1 40000 typ host\n" +
		"a=candidate:f2 1 udp 2130706431 ::ffff:10.0.0.1 40000 typ host\n" +
		"a=candidate:f3 2 udp 2130706430 10.0.0.1 40001 typ host\n" +
		"a=candidate:f4 1 tcp 2130706431 10.0.0.1 40002 typ host tcptype passive\n" +
		"a=candidate:f5 1 udp 2130706431 10.0.0.2 40003 typ host\n" +
		"a=candidate:f6 1 udp 1694498815 10.0.0.1 40004 typ srflx\n" +
		"a=end-of-candidates\n" +
		"m=audio 55555 UDP/TLS/RTP/SAVPF 111\n" +
		"c=IN IP4 10.0.0.1\n" +
		"a=candidate:f7 1 udp 2130706431 10.0.0.1 40000 typ host\n" +
		"a=end-of-candidates"
	const candidate1 = "a=candidate:6023c8b9b02952240a967e214ab81a14 1 udp 1694498815 198.51.100.7 40000 typ srflx raddr 0.0.0.0 rport 0\r\n"
	const candidate2 = "a=candidate:6023c8b9b02952240a967e214ab81a14 2 udp 1694498814 198.51.100.7 40001 typ srflx raddr 0.0.0.0 rport 0\r\n"
	const want = "m=video 40000 UDP/TLS/RTP/SAVPF 97\r\n" +
		"c=IN IP4 198.51.100.7\r\n" + candidate1 + candidate2 +
		"a=end-of-candidates\r\n" +
		"m=audio 40000 UDP/TLS/RTP/SAVPF 111\r\n" +
		"c=IN IP4 198.51.100.7\r\n" + candidate1 +
		"a=end-of-candidates"
	opts := Options{HidePrivate: true, PublicIP: " 198.51.100.7 ", BaseIP: "10.0.0.1"}
	assertSDP(t, Sanitize(input, opts), want)
	assertSDP(t, Sanitize(want, opts), want)

	opts.HidePrivate = false
	wantUnhidden := strings.ReplaceAll(input, "\n", "\r\n")
	wantUnhidden = strings.Replace(wantUnhidden, "a=end-of-candidates", candidate1+candidate2+"a=end-of-candidates", 1)
	i := strings.LastIndex(wantUnhidden, "a=end-of-candidates")
	wantUnhidden = wantUnhidden[:i] + candidate1 + wantUnhidden[i:]
	assertSDP(t, Sanitize(input, opts), wantUnhidden)
	assertSDP(t, Sanitize(wantUnhidden, opts), wantUnhidden)
}

func TestSanitizeCanonicalPinAndDuplicate(t *testing.T) {
	const input = "m=video 9000 UDP/TLS/RTP/SAVPF 97\n" +
		"c=IN IP6 fd00::1\n" +
		"a=candidate:f1 1 udp 2130706431 fd00:0::1 9000 typ host\n"
	opts := Options{HidePrivate: true, PublicIP: "2001:0DB8::0007", BaseIP: "fd00::1"}
	const header = "m=video 9000 UDP/TLS/RTP/SAVPF 97\r\nc=IN IP6 2001:db8::7\r\n"
	const injected = "a=candidate:e56cccc3114993acde71cffc28bd22a9 1 udp 1694498815 2001:db8::7 9000 typ srflx raddr 0.0.0.0 rport 0\r\n"
	assertSDP(t, Sanitize(input, opts), header+injected)

	const existing = "a=candidate:f2 1 udp 1694498815 2001:DB8::7 9000 typ srflx raddr fd00::1 rport 9000"
	const masked = "a=candidate:f2 1 udp 1694498815 2001:DB8::7 9000 typ srflx raddr 0.0.0.0 rport 0"
	assertSDP(t, Sanitize(input+existing, opts), header+masked)
}

func TestSanitizeInvalidPinAndDisabled(t *testing.T) {
	const input = "m=video 40000 UDP/TLS/RTP/SAVPF 97\n" +
		"c=IN IP4 192.168.8.100\n" +
		"a=candidate:f1 1 udp 2130706431 192.168.8.100 40000 typ host\n"
	for _, opts := range []Options{
		{},
		{PublicIP: "10.0.0.8", BaseIP: "192.168.8.100"},
		{PublicIP: "::ffff:100.64.0.1", BaseIP: "192.168.8.100"},
		{PublicIP: "2001:db8::7%fixture", BaseIP: "192.168.8.100"},
		{PublicIP: "pin.example", BaseIP: "192.168.8.100"},
		{PublicIP: "192.0.2.1", BaseIP: ""},
		{PublicIP: "192.0.2.1", BaseIP: "base.example"},
	} {
		assertSDP(t, Sanitize(input, opts), input)
		opts.HidePrivate = true
		assertSDP(t, Sanitize(input, opts), "m=video 9 UDP/TLS/RTP/SAVPF 97\r\nc=IN IP4 0.0.0.0\r\n")
	}
}

func TestSanitizeMalformedAddressFields(t *testing.T) {
	const input = "m=video 40000 UDP/TLS/RTP/SAVPF 97\n" +
		"c=IN IP4\t10.0.0.1 junk\n" +
		"a=rtcp:9 IN IP6\tfd00::1 junk\n" +
		"a=rtcp:10.0.0.1 IN IP4 192.0.2.1\n" +
		" A=CANDIDATE:f1 1 udp 1 10.0.0.1 bad-port typ host\n" +
		"a=candidate:f2 bad-component udp 1 10.0.0.1 40000 typ host\n" +
		"a=candidate:f3 1 udp not-priority 10.0.0.1 40000 typ host\n" +
		"a=candidate:f4 1 udp 1 10.0.0.1 0 typ host\n" +
		"a=candidate:f5 1 udp 1 10.0.0.1 65536 typ host\n" +
		"a=candidate:f6 1 udp 1 192.0.2.1 40000 typ srflx raddr\n" +
		"a=candidate:f7 1 udp 1 192.0.2.1 40001 typ srflx RADDR fixture.local RPORT 40000\n" +
		"\ta=REMOTE-CANDIDATES:1 10.0.0.1 40000\r" +
		"a=end-of-candidates"
	const want = "m=video 40001 UDP/TLS/RTP/SAVPF 97\r\n" +
		"c=IN IP4 192.0.2.1\r\na=rtcp:9 IN IP4 0.0.0.0\r\n" +
		"a=candidate:f7 1 udp 1 192.0.2.1 40001 typ srflx RADDR 0.0.0.0 RPORT 0\r\n" +
		"a=end-of-candidates"
	assertSDP(t, Sanitize(input, Options{HidePrivate: true, PublicIP: "198.51.100.7", BaseIP: "10.0.0.1"}), want)
	assertSDP(t, Sanitize("", Options{HidePrivate: true}), "")
}

func TestSanitizeInheritedConnectionAndRejectedMedia(t *testing.T) {
	const input = "v=0\n" +
		"c=IN IP4 10.0.0.1\n" +
		"m=video 40000/2 UDP/TLS/RTP/SAVPF 97\n" +
		"i=test video\n" +
		"a=candidate:f1 1 udp 1 192.0.2.1 40001 typ host\n" +
		"m=audio 40002 UDP/TLS/RTP/SAVPF 111\n" +
		"m=audio 0 UDP/TLS/RTP/SAVPF 111\n" +
		"c=IN IP4 10.0.0.1\n" +
		"m=audio 40003 UDP/TLS/RTP/SAVPF 111\n" +
		"c=IN IP4 192.0.2.2\n"
	const want = "v=0\r\n" +
		"c=IN IP4 0.0.0.0\r\n" +
		"m=video 40001/2 UDP/TLS/RTP/SAVPF 97\r\n" +
		"i=test video\r\n" +
		"c=IN IP4 192.0.2.1\r\n" +
		"a=candidate:f1 1 udp 1 192.0.2.1 40001 typ host\r\n" +
		"m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n" +
		"m=audio 0 UDP/TLS/RTP/SAVPF 111\r\n" +
		"c=IN IP4 0.0.0.0\r\n" +
		"m=audio 40003 UDP/TLS/RTP/SAVPF 111\r\n" +
		"c=IN IP4 192.0.2.2\r\n"
	assertSDP(t, Sanitize(input, Options{HidePrivate: true}), want)
}

func assertSDP(t *testing.T, got, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("SDP mismatch\ngot:  %q\nwant: %q", got, want)
	}
}
