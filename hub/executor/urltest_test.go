package executor

import (
	"testing"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/config"
)

// A config parsed for a while, as the Android client does to test servers
// without the tunnel, gives back the url-test keys of the loaded one.
func TestTemporaryUpdateGeneralGivesBackTheUrlTestKeys(t *testing.T) {
	loaded := adapter.URLTestConfig{Method: "GET", URL: "https://check.example.com/ping", Status: "200"}
	adapter.SetURLTestConfig(loaded.Method, loaded.URL, loaded.Status)
	t.Cleanup(func() { adapter.SetURLTestConfig("", "", "") })

	restore := temporaryUpdateGeneral(&config.General{TestMethod: "HEAD"})
	if got := adapter.URLTestConfigNow(); got != (adapter.URLTestConfig{Method: "HEAD"}) {
		t.Fatalf("на время разбора %+v", got)
	}
	restore()
	if got := adapter.URLTestConfigNow(); got != loaded {
		t.Fatalf("после разбора %+v, а не %+v", got, loaded)
	}
}
