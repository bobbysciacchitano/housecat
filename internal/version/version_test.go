package version

import "testing"

func TestPick(t *testing.T) {
	for _, tt := range [][3]string{
		{"v1.0.0", "v0.9.0", "v1.0.0"}, {"dev", "v1.0.0", "v1.0.0"}, {"dev", "(devel)", "dev"}, {"dev", "", "dev"},
	} {
		if got := pick(tt[0], tt[1]); got != tt[2] {
			t.Errorf("pick(%q, %q) = %q, want %q", tt[0], tt[1], got, tt[2])
		}
	}
}
