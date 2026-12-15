package config

import "testing"

// A url-test value the core cannot use does not fail the config: it is left
// out, and delay tests go as without it.
func TestUrlTestKeysInTheConfig(t *testing.T) {
	for _, tc := range []struct {
		raw                     RawConfig
		method, address, status string
	}{
		{RawConfig{}, "HEAD", "", ""},
		{RawConfig{URLTestMethod: "Get", URLTestURL: "https://check.example.com", URLTestStatus: "200"}, "GET", "https://check.example.com", "200"},
		{RawConfig{URLTestMethod: "POST", URLTestURL: "https://check.example.com", URLTestStatus: "200"}, "HEAD", "", ""},
		{RawConfig{URLTestMethod: "GET", URLTestURL: "check.example.com", URLTestStatus: "two hundred"}, "GET", "", ""},
	} {
		general, err := parseGeneral(&tc.raw)
		if err != nil {
			t.Fatalf("%+v: %v", tc.raw, err)
		}
		if general.TestMethod != tc.method || general.TestURL != tc.address || general.TestStatus != tc.status {
			t.Fatalf("%q %q %q: %q %q %q", tc.raw.URLTestMethod, tc.raw.URLTestURL, tc.raw.URLTestStatus, general.TestMethod, general.TestURL, general.TestStatus)
		}
	}
}
