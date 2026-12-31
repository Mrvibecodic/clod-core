package tls

import "testing"

func TestBrowserOf(t *testing.T) {
	for fingerprint, want := range map[string]string{
		"": Chrome, "none": Chrome, "wrong": Chrome,
		"chrome": Chrome, "edge": Chrome, "360": Chrome, "qq": Chrome, "android": Chrome, "randomized": Chrome,
		"firefox": Firefox, "firefox120": Firefox,
		"safari": Safari, "safari16": Safari, "ios": Safari,
	} {
		if got := BrowserOf(fingerprint); got != want {
			t.Errorf("%q: got %s, want %s", fingerprint, got, want)
		}
	}
	random, _ := GetFingerprint("random")
	if first := BrowserOf("random"); first != BrowserOf("random") || random.Client == "Firefox" && first != Firefox {
		t.Errorf("random %s: got %s", random.Client, first)
	}
}
