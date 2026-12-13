package ufanet

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"
)

const playlistBase = "https://cam.ufanet.ru/outer/live/index.m3u8?token=base-private"

func TestRewritePlaylistPinnedFixtures(t *testing.T) {
	// Expected output shape and decoded resource URLs were compared offline
	// with the pinned Python rewrite (2d9667fa5862e34a8cf7240a017bc40a61cc5a61),
	// executing only its pure helpers with a synthetic secret and numbering
	// the randomized Fernet tokens in order of appearance.
	input := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:7",
		`#EXT-X-MAP:BYTERANGE="100@0",uri="../init.mp4?token=map-private"`,
		`#EXT-X-KEY:METHOD=AES-128,URI="https://CAM.ufanet.ru:443/keys/key.bin?token=key-private&part=a,b",IV=0x100`,
		`#EXT-X-PART:DURATION=0.25,URI="//cam.ufanet.ru/parts/1.m4s?token=part-private"`,
		"#EXTINF:2,",
		"  ./seg//雪.m4s?token=segment-private&b=%2f&a=1&a=2  ",
		"#EXT-X-BYTERANGE:20@100",
		"/outer/live/other.ts?",
		"#EXT-X-ENDLIST",
		"",
	}, "\r\n")
	shape := `#EXTM3U
#EXT-X-VERSION:7
#EXT-X-MAP:BYTERANGE="100@0",URI="%s<1>%s"
#EXT-X-KEY:METHOD=AES-128,URI="%s<2>%s",IV=0x100
#EXT-X-PART:DURATION=0.25,URI="%s<3>%s"
#EXTINF:2,
%s<4>%s
#EXT-X-BYTERANGE:20@100
%s<5>%s
#EXT-X-ENDLIST
`
	wantURLs := []string{
		"https://cam.ufanet.ru/outer/init.mp4?token=map-private",
		"https://CAM.ufanet.ru:443/keys/key.bin?token=key-private&part=a,b",
		"https://cam.ufanet.ru/parts/1.m4s?token=part-private",
		"https://cam.ufanet.ru/outer/live/seg/雪.m4s?token=segment-private&b=%2f&a=1&a=2",
		"https://cam.ufanet.ru/outer/live/other.ts?",
	}
	codec, err := NewCodec("synthetic-test-secret")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_750_000_000, 0)
	for _, tc := range []struct{ scope, prefix, suffix string }{
		{LiveScope, "u-", ".ts"},
		{"archive:100:60", "resource/", "?start=100&duration=60"},
	} {
		t.Run(tc.scope, func(t *testing.T) {
			got, err := codec.RewritePlaylist("\xef\xbb\xbf"+input, playlistBase, vectorHost, 12, tc.scope, now)
			if err != nil {
				t.Fatal(err)
			}
			for _, forbidden := range []string{"private", "ufanet.ru", "https:", "token=", "synthetic-test-secret"} {
				if strings.Contains(got, forbidden) {
					t.Fatalf("output contains %q", forbidden)
				}
			}
			pattern := regexp.MustCompile(regexp.QuoteMeta(tc.prefix) + `([A-Za-z0-9_-]+={0,2})` + regexp.QuoteMeta(tc.suffix))
			matches := pattern.FindAllStringSubmatch(got, -1)
			if len(matches) != len(wantURLs) {
				t.Fatalf("got %d descriptors, want %d", len(matches), len(wantURLs))
			}
			for i, match := range matches {
				token := match[1]
				mediaURL, host, err := codec.OpenResource(token, 12, tc.scope, now)
				if err != nil || mediaURL != wantURLs[i] || host != vectorHost {
					t.Fatalf("descriptor %d decoded to %q, %q, %v; want %q", i, mediaURL, host, err, wantURLs[i])
				}
				if _, _, err := codec.OpenResource(token, 13, tc.scope, now); err != ErrInvalidResource {
					t.Fatal("descriptor accepted for a different camera")
				}
				for _, scope := range []string{LiveScope, "archive:100:60", "archive:101:60", "archive:100:61"} {
					if scope != tc.scope {
						if _, _, err := codec.OpenResource(token, 12, scope, now); err != ErrInvalidResource {
							t.Fatalf("descriptor accepted for scope %q", scope)
						}
					}
				}
			}
			i := 0
			normalized := pattern.ReplaceAllStringFunc(got, func(string) string {
				i++
				return fmt.Sprintf("%s<%d>%s", tc.prefix, i, tc.suffix)
			})
			p, s := tc.prefix, tc.suffix
			if want := fmt.Sprintf(shape, p, s, p, s, p, s, p, s, p, s); normalized != want {
				t.Fatalf("normalized output:\n%s\nwant:\n%s", normalized, want)
			}
		})
	}
}

func TestRewritePlaylistRejectsInvalidInput(t *testing.T) {
	codec, _ := NewCodec("synthetic-test-secret")
	now := time.Unix(1_750_000_000, 0)
	for _, tc := range []struct{ name, entry string }{
		{"external absolute", "https://evil.example/segment.ts"},
		{"external attribute", `#EXT-X-KEY:METHOD=AES-128,URI="https://evil.example/key"`},
		{"same suffix different host", "//other.ufanet.ru/segment.ts"},
		{"host suffix trick", "https://cam.ufanet.ru.invalid/segment.ts"},
		{"userinfo", "https://user:pass@cam.ufanet.ru/secret.ts"},
		{"port", "https://cam.ufanet.ru:444/segment.ts"},
		{"scheme", "http://cam.ufanet.ru/segment.ts"},
		{"fragment", "segment.ts#"},
		{"opaque", "https:segment.ts"},
		{"empty authority", "///segment.ts"},
		{"backslash", `dir\segment.ts`},
		{"invalid query escape", "segment.ts?q=%zz"},
		{"invalid path escape", "segment%zz.ts"},
		{"invalid UTF-8", "segment\xff.ts"},
		{"control character", "segment\x00.ts"},
		{"nested playlist", "nested.M3U8?token=private"},
		{"encoded nested playlist", `#EXT-X-MAP:URI="nested.%6d3u8"`},
		{"master playlist", "#EXT-X-STREAM-INF:BANDWIDTH=2000\nvariant"},
		{"unquoted URI", `#EXT-X-MAP:URI=private`},
		{"empty URI", `#EXT-X-MAP:URI=""`},
		{"truncated URI", `#EXT-X-MAP:URI="private`},
		{"second malformed URI", `#EXT-X-MAP:URI="map.mp4",uri=private`},
		{"duplicate URI", `#EXT-X-KEY:URI="a",uri="b",METHOD=AES-128`},
		{"missing URI", `#EXT-X-MAP:BYTERANGE="100@0"`},
		{"URI inside attribute", `#EXT-X-KEY:METHOD=AES-128,KEYFORMAT="URI=https://cam.ufanet.ru/private"`},
		{"unsupported URI-shaped attribute", `#EXT-X-MAP:URI="init.mp4",OTHER-URI="https://cam.ufanet.ru/private"`},
		{"unsupported metadata", `#EXT-X-DATERANGE:ID="private"`},
		{"variable substitution", `{$PRIVATE}/segment.ts`},
		{"token collision", "seg.ts?token=first&foo=\nseg.ts?foo&ToKeN=second"},
		{"query encoding collision", "seg.ts?a=%2F\nseg.ts?a=%2f"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := codec.RewritePlaylist("#EXTM3U\nok.ts\n"+tc.entry, playlistBase, vectorHost, 12, LiveScope, now)
			if err == nil || got != "" {
				t.Fatalf("invalid playlist returned output or no error: %v", err)
			}
			if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), vectorHost) {
				t.Fatal("error exposed upstream data")
			}
		})
	}
	const empty = "#EXTM3U"
	if out, err := codec.RewritePlaylist(empty, "https://other.ufanet.ru/index.m3u8", vectorHost, 12, LiveScope, now); out != "" || err != ErrInvalidMediaURL {
		t.Fatalf("unexpected result for wrong base host: %v", err)
	}
	for _, scope := range []string{"", "archive:0100:60", "archive:100:0", "archive:100:86401", "live?token=private"} {
		if out, err := codec.RewritePlaylist(empty, playlistBase, vectorHost, 12, scope, now); out != "" || err != ErrInvalidResource {
			t.Fatalf("unexpected result for scope %q: %v", scope, err)
		}
	}
	if out, err := codec.RewritePlaylist("#EXTM3UX\n", playlistBase, vectorHost, 12, LiveScope, now); out != "" || err != ErrInvalidMedia {
		t.Fatalf("unexpected result for invalid header: %v", err)
	}
}

func TestRewritePlaylistDropsFreeText(t *testing.T) {
	codec, _ := NewCodec("synthetic-test-secret")
	input := "#EXTM3U\r# provider-private https://cam.ufanet.ru/secret\r\n#EXTINF:2.5,provider-private title\n" +
		"#EXT-X-KEY:METHOD=NONE\n#EXT-X-PROGRAM-DATE-TIME:2026-01-02T03:04:05.001+03:00\n" +
		"seg.ts?a=1&b=2\nseg.ts?b=2&a=1\n./seg.ts?a=1&b=2\n\n"
	got, err := codec.RewritePlaylist(input, playlistBase, vectorHost, 12, LiveScope, time.Unix(1_750_000_000, 0))
	if err != nil {
		t.Fatal(err)
	}
	want := "#EXTM3U\n#EXTINF:2.5,\n#EXT-X-KEY:METHOD=NONE\n#EXT-X-PROGRAM-DATE-TIME:2026-01-02T03:04:05.001+03:00\n<local>\n<local>\n<local>\n\n"
	pattern := regexp.MustCompile(`(?m)^u-[A-Za-z0-9_-]+={0,2}\.ts$`)
	if got := pattern.ReplaceAllString(got, "<local>"); got != want {
		t.Fatalf("normalized output:\n%s\nwant:\n%s", got, want)
	}
}

func TestRewritePlaylistLimits(t *testing.T) {
	codec, _ := NewCodec("synthetic-test-secret")
	now := time.Unix(1_750_000_000, 0)
	// The long base directory is inherited by short relative references;
	// output expansion must be bounded independently of input and count.
	longBase := "https://cam.ufanet.ru/" + strings.Repeat("x", 5000) + "/index.m3u8"
	for _, tc := range []struct{ name, input, base string }{
		{"input bytes", "#EXTM3U\n#" + strings.Repeat("x", maxPlaylistBytes), playlistBase},
		{"reference count", "#EXTM3U\n" + strings.Repeat("a\n", maxPlaylistReferences+1), playlistBase},
		{"output expansion", "#EXTM3U\n" + strings.Repeat("a\n", 1000), longBase},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := codec.RewritePlaylist(tc.input, tc.base, vectorHost, 12, LiveScope, now); err != ErrMediaTooLarge || got != "" {
				t.Fatalf("limit returned output or unexpected error: %v", err)
			}
		})
	}
}
