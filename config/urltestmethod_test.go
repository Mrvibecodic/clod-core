package config

import "testing"

// An unknown url-test-method does not fail the config: delay tests send HEAD.
func TestUrlTestMethodInTheConfig(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{"", "HEAD"},
		{"Get", "GET"},
		{"POST", "HEAD"},
	} {
		general, err := parseGeneral(&RawConfig{URLTestMethod: tc.raw})
		if err != nil {
			t.Fatalf("%q: %v", tc.raw, err)
		}
		if general.TestMethod != tc.want {
			t.Fatalf("url-test-method %q: %q, а не %q", tc.raw, general.TestMethod, tc.want)
		}
	}
}
