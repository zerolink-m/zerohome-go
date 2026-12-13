package identity

import (
	"strings"
	"testing"
)

func TestSafeNodeDirName(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"node-1.a_b", "node-1.a_b"}, {"a/b c", "a_b_c"}, {"../etc", "___etc"},
		{"..", "__"}, {".", "node"}, {"", "node"}, {"узел", "____"},
		{"../../x/..", "______x___"}, {strings.Repeat("a", 65), strings.Repeat("a", 64)},
	} {
		if got := SafeNodeDirName(tc.raw); got != tc.want {
			t.Errorf("SafeNodeDirName(%q) = %q; want %q", tc.raw, got, tc.want)
		}
	}
}
