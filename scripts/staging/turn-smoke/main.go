// The staging launcher runs this probe in coturn's network-none container.
package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/pion/stun/v3"
	"github.com/pion/turn/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	host = "127.0.0.1"
	port = 3478
	ttl  = 60
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "TURN smoke:", err)
		os.Exit(1)
	}
}

func run() error {
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 66))
	if err != nil || len(raw) != 65 || raw[64] != '\n' {
		return errors.New("expected a fresh 32-byte hex secret on stdin")
	}
	if _, err := hex.DecodeString(string(raw[:64])); err != nil {
		return errors.New("invalid hex secret on stdin")
	}
	if err := waitForCoturn(); err != nil {
		return err
	}

	cfg := store.WebRTCICEConfig{
		TURNServer:           "turn:" + net.JoinHostPort(host, strconv.Itoa(port)),
		TURNSecret:           string(raw[:64]),
		CredentialTTLSeconds: ttl,
	}
	wrong := cfg
	wrong.TURNSecret += "-wrong"
	now := time.Now()
	for _, tc := range []struct {
		name string
		cfg  store.WebRTCICEConfig
		at   time.Time
		deny bool
	}{
		{"valid", cfg, now, false},
		{"wrong HMAC", wrong, now, true},
		{"expired", cfg, now.Add(-2 * ttl * time.Second), true},
	} {
		ice, err := tc.cfg.ClientICE(tc.at, 0)
		if err != nil || len(ice.Servers) != 1 || ice.TTL != ttl {
			return fmt.Errorf("%s: unexpected Go ICE configuration", tc.name)
		}
		server := ice.Servers[0]
		// Check that the negatives differ from the positive in only the intended
		// way: wrong signer's key versus an already expired, correctly signed name.
		if len(server.URLs) != 1 || server.Credential == "" ||
			server.Username != strconv.FormatInt(tc.at.Unix()+ttl, 10) {
			return fmt.Errorf("%s: unexpected Go ICE server or credential lifetime", tc.name)
		}
		if err := allocate(tc.name, server, tc.deny); err != nil {
			return fmt.Errorf("%s: %w", tc.name, err)
		}
	}
	return nil
}

// Probe readiness with a Binding transaction against the same local listener;
// do not classify a startup race or a lost packet as an auth rejection.
func waitForCoturn() error {
	conn, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		return fmt.Errorf("open loopback readiness socket: %w", err)
	}
	defer conn.Close()
	buf := make([]byte, 2048)
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		req := stun.MustBuild(stun.TransactionID, stun.BindingRequest, stun.Fingerprint)
		if err := conn.SetDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
			return err
		}
		if _, err := conn.Write(req.Raw); err == nil {
			if n, err := conn.Read(buf); err == nil {
				res := &stun.Message{Raw: buf[:n]}
				if res.Decode() == nil && res.Type == stun.BindingSuccess && res.TransactionID == req.TransactionID {
					return nil
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return errors.New("coturn did not answer a loopback Binding request")
}

func allocate(name string, server store.WebRTCICEServer, deny bool) error {
	uri, err := stun.ParseURI(server.URLs[0])
	if err != nil || uri.Scheme != stun.SchemeTypeTURN || uri.Proto != stun.ProtoTypeUDP ||
		uri.Host != host || uri.Port != port {
		return errors.New("Go ICE URL is not the expected UDP loopback TURN listener")
	}
	// Use a fresh socket for each allocation so a successful allocation cannot
	// affect the wrong/expired tests via an existing TURN five-tuple.
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}
	defer conn.Close()
	client, err := turn.NewClient(&turn.ClientConfig{
		Conn: conn, TURNServerAddr: net.JoinHostPort(uri.Host, strconv.Itoa(uri.Port)),
		Username: server.Username, Password: server.Credential, RTO: 50 * time.Millisecond,
	})
	if err != nil {
		return fmt.Errorf("could not initialize TURN client (%T)", err)
	}
	defer client.Close()
	if err := client.Listen(); err != nil {
		return fmt.Errorf("could not start TURN client (%T)", err)
	}
	relay, err := client.Allocate()
	if err != nil {
		var reply *stun.TurnError
		if !errors.As(err, &reply) || reply.StunMessageType != stun.NewType(stun.MethodAllocate, stun.ClassErrorResponse) {
			return fmt.Errorf("no TURN Allocate success or explicit rejection (%T)", err)
		}
		code := reply.ErrorCodeAttr.Code
		if !deny || (code != stun.CodeUnauthorized && code != stun.CodeWrongCredentials) {
			return fmt.Errorf("unexpected TURN Allocate error %d", code)
		}
		fmt.Printf("PASS: %s credentials denied by coturn (Allocate %d)\n", name, code)
		return nil
	}
	defer relay.Close()
	if deny {
		return errors.New("TURN allocation unexpectedly succeeded")
	}
	addr, ok := relay.LocalAddr().(*net.UDPAddr)
	if !ok || !addr.IP.Equal(net.IPv4(127, 0, 0, 1)) || addr.Port < 49160 || addr.Port > 49169 {
		return errors.New("allocated relay address is outside the configured loopback range")
	}
	fmt.Printf("PASS: TURN relay allocated at %s\n", addr)
	return nil
}
