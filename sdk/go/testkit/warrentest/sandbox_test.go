package warrentest

import "testing"

func TestParseLimits(t *testing.T) {
	base := Limits{Memory: 2 << 30, Tasks: 4096}
	cases := []struct {
		in   string
		want Limits
		bad  bool
	}{
		{"", base, false},
		{"memory=64M", Limits{64 << 20, 4096}, false},
		{"memory=1G,tasks=200", Limits{1 << 30, 200}, false},
		{"tasks=7", Limits{2 << 30, 7}, false},
		{"memory=4096", Limits{4096, 4096}, false},
		{"memory=0", base, true},
		{"memory=lots", base, true},
		{"tasks=-1", base, true},
		{"cpu=3", base, true},
		{"memory", base, true},
	}
	for _, c := range cases {
		got, err := parseLimits(c.in, base)
		if (err != nil) != c.bad {
			t.Errorf("%q: error %v, want error %v", c.in, err, c.bad)
		} else if err == nil && got != c.want {
			t.Errorf("%q: %+v, want %+v", c.in, got, c.want)
		}
	}
}

func TestFormatSize(t *testing.T) {
	for in, want := range map[int64]string{64 << 20: "64M", 1 << 30: "1G", 1500: "1500", 3 << 29: "1536M"} {
		if got := formatSize(in); got != want {
			t.Errorf("formatSize(%d) = %q, want %q", in, got, want)
		}
	}
}

func TestSandboxModeRejectsUnknown(t *testing.T) {
	t.Setenv(envSandbox, "sometimes")
	if _, err := sandboxMode(); err == nil {
		t.Fatal("an unknown mode was accepted")
	}
	for _, ok := range []string{"", "require", "fallback", "off"} {
		t.Setenv(envSandbox, ok)
		if _, err := sandboxMode(); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
}

// A package that registered no helper and passed no Dispatch is not moved
// into a scope.
func TestNoScopeWithoutChildren(t *testing.T) {
	if startsChildren(0, &mainConfig{}) {
		t.Fatal("a package with no helper and no Dispatch wants a scope")
	}
	if !startsChildren(1, &mainConfig{}) {
		t.Fatal("a package with a helper does not want a scope")
	}
	if !startsChildren(0, &mainConfig{dispatch: []func() (bool, int){nil}}) {
		t.Fatal("a package with Dispatch does not want a scope")
	}
}

func TestLimitsOption(t *testing.T) {
	cfg := &mainConfig{limits: &Limits{Memory: 100 << 20}}
	got, err := limitsFor(cfg)
	if err != nil || got.Memory != 100<<20 || got.Tasks != 4096 {
		t.Fatalf("limitsFor = %+v, %v", got, err)
	}
	t.Setenv(envLimits, "memory=64M")
	if got, _ := limitsFor(cfg); got.Memory != 64<<20 {
		t.Fatalf("the environment did not override the option: %+v", got)
	}
}
