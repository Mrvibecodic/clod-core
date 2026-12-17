package common

import (
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/metacubex/mihomo/component/geodata"
	"github.com/metacubex/mihomo/component/geodata/router"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func passGeoLoadRetry[T any](l *geoLoad[T]) {
	failed := *l.failed.Load()
	failed.at = failed.at.Add(-geoLoadRetry)
	l.failed.Store(&failed)
}

func TestGeoLoad(t *testing.T) {
	var l geoLoad[int]
	var loads int
	fail := errors.New("fail")
	broken := func(string) (int, error) { loads++; return 0, fail }
	ready := func(string) (int, error) { loads++; return 7, nil }

	for i := 0; i < 3; i++ {
		_, err := l.get(broken, "test")
		assert.Equal(t, fail, err)
	}
	assert.Equal(t, 1, loads, "a failed load is not repeated at once")

	passGeoLoadRetry(&l)
	for i := 0; i < 2; i++ {
		_, err := l.get(broken, "test")
		assert.Equal(t, fail, err)
	}
	assert.Equal(t, 2, loads, "the wait starts over with every failure")

	passGeoLoadRetry(&l)
	for i := 0; i < 2; i++ {
		v, err := l.get(ready, "test")
		assert.NoError(t, err)
		assert.Equal(t, 7, v)
	}
	assert.Equal(t, 4, loads, "a rule that loads is not held back")
}

func TestGeoLoadFailureOvertakenBySuccess(t *testing.T) {
	var l geoLoad[int]
	ready := func(string) (int, error) { return 7, nil }
	_, err := l.get(func(string) (int, error) {
		_, err := l.get(func(string) (int, error) { return 0, errors.New("fail") }, "test")
		assert.Error(t, err)
		return 7, nil
	}, "test")
	require.NoError(t, err)

	_, err = l.get(ready, "test")
	assert.NoError(t, err)
}

func TestGeoRulesRecoverFromFailedLoad(t *testing.T) {
	home, mode := C.Path.HomeDir(), geodata.GeodataMode()
	clear := func() {
		geodata.ClearGeoSiteCache()
		geodata.ClearGeoIPCache()
	}
	C.SetHomeDir(t.TempDir())
	geodata.SetGeodataMode(true)
	clear()
	t.Cleanup(func() {
		C.SetHomeDir(home)
		geodata.SetGeodataMode(mode)
		clear()
	})

	domains := []*router.Domain{{Type: router.Domain_Domain, Value: "a.example"}}
	cidr := []*router.CIDR{{Ip: []byte{192, 0, 2, 0}, Prefix: 24}}
	files := map[string]proto.Message{
		"GeoSite.dat": &router.GeoSiteList{Entry: []*router.GeoSite{{CountryCode: "CN", Domain: domains}, {CountryCode: "TEST", Domain: domains}}},
		"GeoIP.dat":   &router.GeoIPList{Entry: []*router.GeoIP{{CountryCode: "CN", Cidr: cidr}, {CountryCode: "TEST", Cidr: cidr}}},
	}
	write := func() {
		for name, list := range files {
			data, err := proto.Marshal(list)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(C.Path.HomeDir(), name), data, 0o644))
		}
	}
	remove := func() {
		for name := range files {
			require.NoError(t, os.Remove(filepath.Join(C.Path.HomeDir(), name)))
		}
	}

	write()
	site, err := NewGEOSITE("test", "")
	require.NoError(t, err)
	ip, err := NewGEOIP("test", "", false, true)
	require.NoError(t, err)

	match := func(want bool, message string) {
		t.Helper()
		assert.Equal(t, want, site.MatchDomain("www.a.example"), "GEOSITE: "+message)
		assert.Equal(t, want, ip.MatchIp(netip.MustParseAddr("192.0.2.1")), "GEOIP: "+message)
	}
	match(true, "loaded")

	fail := func() {
		remove()
		clear()
		match(false, "no file")
		write()
		match(false, "the retry waits")
	}
	fail()
	passGeoLoadRetry(&site.load)
	passGeoLoadRetry(&ip.load)
	match(true, "loaded again by itself")

	fail()
	clear()
	match(true, "loaded at once from updated files")
}

func TestGeoLoadFailureOfReplacedFiles(t *testing.T) {
	var l geoLoad[int]
	_, err := l.get(func(string) (int, error) {
		geodata.ClearGeoSiteCache()
		return 0, errors.New("fail")
	}, "test")
	require.Error(t, err)

	_, err = l.get(func(string) (int, error) { return 7, nil }, "test")
	assert.NoError(t, err)
}
