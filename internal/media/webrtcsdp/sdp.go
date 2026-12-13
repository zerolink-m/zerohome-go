// Package webrtcsdp rewrites the address fields of locally generated WebRTC SDP.
// It does not gather candidates, resolve names, or validate arbitrary SDP.
package webrtcsdp

import (
	"crypto/md5"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

// Options controls the SDP rewrite. Set HidePrivate to enable address hiding;
// the zero value leaves SDP unchanged. PublicIP and BaseIP are optional IP
// literals. Set them only for a known 1:1 port forward from PublicIP to BaseIP;
// the caller is responsible for constraining the local ICE ports to that range.
// An invalid pin disables candidate injection, not address hiding.
type Options struct {
	HidePrivate      bool
	PublicIP, BaseIP string
}

// This is the Python service's pinned disclosure policy, not a test of global
// routability. In particular, documentation addresses are allowed.
var privateNetworks = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"), netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"), netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
}

// IsPrivateAddress reports whether the address must be withheld under the
// pinned policy. Unknown addresses (including mDNS names) and scoped literals
// are withheld; IPv4-mapped IPv6 addresses use the IPv4 policy.
func IsPrivateAddress(value string) bool {
	ip, err := netip.ParseAddr(strings.TrimSpace(value))
	return err != nil || privateAddress(ip)
}

func privateAddress(ip netip.Addr) bool {
	if !ip.IsValid() || ip.Zone() != "" {
		return true
	}
	ip = ip.Unmap()
	for _, prefix := range privateNetworks {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

const (
	candidatePrefix = "a=candidate:"
	placeholder     = "IN IP4 0.0.0.0"
)

var normalizeLines = strings.NewReplacer("\r\n", "\n", "\r", "\n")

// Sanitize hides private addresses in ICE candidates and SDP connection,
// origin, and RTCP fields, and optionally adds pinned UDP srflx candidates.
// Other fields, including ICE credentials and DTLS fingerprints, are opaque.
// Active rewrites use CRLF and retain the trailing newline if present.
func Sanitize(sdp string, opts Options) string {
	public, _ := netip.ParseAddr(strings.TrimSpace(opts.PublicIP))
	base, _ := netip.ParseAddr(strings.TrimSpace(opts.BaseIP))
	if privateAddress(public) || !base.IsValid() {
		public = netip.Addr{}
	}
	if !opts.HidePrivate && !public.IsValid() {
		return sdp
	}

	lines := strings.Split(normalizeLines.Replace(sdp), "\n")
	trailing := lines[len(lines)-1] == "" && sdp != ""
	if trailing {
		lines = lines[:len(lines)-1]
	}
	out := make([]string, 0, len(lines))
	start := 0
	inheritedPrivate := false
	for end := 1; end <= len(lines); end++ {
		if end < len(lines) && !hasPrefix(lines[end], "m=") {
			continue
		}
		section := lines[start:end]
		media := hasPrefix(section[0], "m=")
		if !media && opts.HidePrivate {
			_, inheritedPrivate = connection(section)
		}
		out = append(out, rewriteSection(section, opts.HidePrivate, public, base, media, inheritedPrivate)...)
		start = end
	}
	result := strings.Join(out, "\r\n")
	if trailing {
		result += "\r\n"
	}
	return result
}

func hasPrefix(line, prefix string) bool {
	line = strings.TrimLeft(line, " \t")
	return len(line) >= len(prefix) && strings.EqualFold(line[:len(prefix)], prefix)
}

type endpoint struct {
	ip   netip.Addr
	port uint64
}

type candidate struct {
	endpoint
	component uint64
	fields    []string
}

func parseCandidate(line string) (candidate, bool) {
	f := strings.Fields(strings.TrimLeft(line, " \t")[len(candidatePrefix):])
	if len(f) < 8 || len(f)%2 != 0 || !strings.EqualFold(f[6], "typ") {
		return candidate{}, false
	}
	component, componentErr := strconv.ParseUint(f[1], 10, 9)
	_, priorityErr := strconv.ParseUint(f[3], 10, 32)
	port, portErr := strconv.ParseUint(f[5], 10, 16)
	if componentErr != nil || component == 0 || component > 256 || priorityErr != nil || portErr != nil || port == 0 {
		return candidate{}, false
	}
	ip, _ := netip.ParseAddr(f[4])
	return candidate{endpoint{ip, port}, component, f}, true
}

func maskRelated(f []string) bool {
	masked := false
	for i := 8; i < len(f); i += 2 {
		if strings.EqualFold(f[i], "raddr") && IsPrivateAddress(f[i+1]) {
			f[i+1] = "0.0.0.0"
			masked = true
		}
	}
	if masked {
		for i := 8; i < len(f); i += 2 {
			if strings.EqualFold(f[i], "rport") {
				f[i+1] = "0"
			}
		}
	}
	return masked
}

func publicCandidate(ep endpoint, component uint64) string {
	// Match aioice's deterministic foundation identifier, not a security hash.
	foundation := md5.Sum([]byte("srflx|udp|" + ep.ip.String()))
	priority := uint64(100<<24|65535<<8) + 256 - component
	return fmt.Sprintf("%s%x %d udp %d %s %d typ srflx raddr 0.0.0.0 rport 0",
		candidatePrefix, foundation, component, priority, ep.ip, ep.port)
}

func rewriteSection(lines []string, hide bool, public, base netip.Addr, media, inheritedPrivate bool) []string {
	var existing map[endpoint]bool
	if public.IsValid() {
		existing = make(map[endpoint]bool)
		for _, line := range lines {
			if hasPrefix(line, candidatePrefix) {
				if c, ok := parseCandidate(line); ok && (!hide || !privateAddress(c.ip)) {
					existing[endpoint{c.ip.Unmap(), c.port}] = true
				}
			}
		}
	}

	var first, injectedFirst endpoint
	var injected []string
	out := make([]string, 0, len(lines))
	lastCandidate, endOfCandidates := -1, -1
	for _, line := range lines {
		switch {
		case hasPrefix(line, candidatePrefix):
			c, ok := parseCandidate(line)
			if !ok {
				if !hide {
					out = append(out, line)
				}
				continue
			}
			if public.IsValid() && c.ip.Unmap() == base.Unmap() &&
				strings.EqualFold(c.fields[7], "host") && strings.EqualFold(c.fields[2], "udp") {
				key := endpoint{public.Unmap(), c.port}
				if !existing[key] {
					ep := endpoint{public, c.port}
					injected = append(injected, publicCandidate(ep, c.component))
					existing[key] = true
					if !injectedFirst.ip.IsValid() {
						injectedFirst = ep
					}
				}
			}
			if hide && privateAddress(c.ip) {
				continue
			}
			if !first.ip.IsValid() {
				first = c.endpoint
			}
			if hide && maskRelated(c.fields) {
				line = candidatePrefix + strings.Join(c.fields, " ")
			}
			lastCandidate = len(out) + 1
		case hide && hasPrefix(line, "a=remote-candidates:"):
			continue
		case strings.EqualFold(strings.TrimSpace(line), "a=end-of-candidates"):
			if endOfCandidates < 0 {
				endOfCandidates = len(out)
			}
		}
		out = append(out, line)
	}
	if len(injected) > 0 {
		at := lastCandidate
		if at < 0 {
			at = len(out)
		}
		if endOfCandidates >= 0 {
			at = min(at, endOfCandidates)
		}
		out = slices.Insert(out, at, injected...)
	}
	if !hide {
		return out
	}
	if !first.ip.IsValid() {
		first = injectedFirst
	}
	return hideAddresses(out, first, media, inheritedPrivate)
}

func connection(lines []string) (present, private bool) {
	for _, line := range lines {
		if hasPrefix(line, "c=") {
			return true, privateSDPAddress(strings.Fields(strings.TrimLeft(line, " \t")[2:]))
		}
	}
	return false, false
}

func privateSDPAddress(fields []string) bool {
	return len(fields) != 3 || !strings.EqualFold(fields[0], "IN") ||
		!(strings.EqualFold(fields[1], "IP4") || strings.EqualFold(fields[1], "IP6")) || IsPrivateAddress(fields[2])
}

func hideAddresses(lines []string, first endpoint, media, inheritedPrivate bool) []string {
	present, private := connection(lines)
	useDefault := media && (private || !present && inheritedPrivate)
	addr := placeholder
	port := uint64(9)
	if first.ip.IsValid() {
		family := "IP4"
		if first.ip.Is6() {
			family = "IP6"
		}
		addr = "IN " + family + " " + first.ip.String()
		port = first.port
	}
	out := lines[:0]
	for _, line := range lines {
		trimmed := strings.TrimLeft(line, " \t")
		switch {
		case hasPrefix(line, "c="):
			if privateSDPAddress(strings.Fields(trimmed[2:])) {
				line = "c=" + addr
			}
		case hasPrefix(line, "o="):
			f := strings.Fields(trimmed[2:])
			if len(f) < 3 {
				continue
			}
			if privateSDPAddress(f[3:]) {
				line = "o=" + strings.Join(f[:3], " ") + " " + placeholder
			}
		case hasPrefix(line, "a=rtcp:"):
			f := strings.Fields(trimmed[len("a=rtcp:"):])
			if len(f) == 0 {
				continue
			}
			if _, err := strconv.ParseUint(f[0], 10, 16); err != nil {
				continue
			}
			if len(f) > 1 && privateSDPAddress(f[1:]) {
				line = "a=rtcp:" + f[0] + " " + placeholder
			}
		case useDefault && hasPrefix(line, "m="):
			line = replaceMediaPort(line, port)
		}
		out = append(out, line)
	}
	if useDefault && !present && first.ip.IsValid() {
		// An inherited private session connection needs a media-level override.
		at := 1
		if len(out) > at && hasPrefix(out[at], "i=") {
			at++
		}
		out = slices.Insert(out, at, "c="+addr)
	}
	return out
}

func replaceMediaPort(line string, port uint64) string {
	f := strings.Fields(line)
	if len(f) < 2 {
		return line
	}
	old, _, _ := strings.Cut(f[1], "/")
	if n, err := strconv.ParseUint(old, 10, 16); err != nil || n == 0 {
		return line // Preserve malformed and rejected media, including m= port 0.
	}
	start := len(line) - len(strings.TrimLeft(line, " \t")) + len(f[0])
	start += len(line[start:]) - len(strings.TrimLeft(line[start:], " \t"))
	if !strings.HasPrefix(line[start:], old) {
		return line
	}
	return line[:start] + strconv.FormatUint(port, 10) + line[start+len(old):]
}
