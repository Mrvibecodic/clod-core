package geodata_test

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/metacubex/mihomo/component/geodata"
	_ "github.com/metacubex/mihomo/component/geodata/memconservative"
	"github.com/metacubex/mihomo/component/geodata/router"
	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func writeGeoSite(t *testing.T, sites ...*router.GeoSite) {
	t.Helper()
	data, err := proto.Marshal(&router.GeoSiteList{Entry: sites})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(C.Path.HomeDir(), "GeoSite.dat"), data, 0o644))
}

func site(name string, domains ...string) *router.GeoSite {
	s := &router.GeoSite{CountryCode: name}
	for _, d := range domains {
		s.Domain = append(s.Domain, &router.Domain{
			Type:      router.Domain_Domain,
			Value:     d,
			Attribute: []*router.Domain_Attribute{{Key: "ads"}},
		})
	}
	return s
}

func setHome(t *testing.T) {
	t.Helper()
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	geodata.ClearGeoSiteCache()
	t.Cleanup(func() {
		C.SetHomeDir(home)
		geodata.ClearGeoSiteCache()
	})
}

func TestGeoSiteKeepsMatcherNotParsedList(t *testing.T) {
	setHome(t)
	writeGeoSite(t, site("TEST", "old.example"))

	matcher, err := geodata.LoadGeoSiteMatcher("test")
	require.NoError(t, err)
	assert.True(t, matcher.ApplyDomain("a.old.example"))

	// Another matcher of the same list is built from the file: the list parsed for the first is gone.
	writeGeoSite(t, site("TEST", "new.example"))
	withAttr, err := geodata.LoadGeoSiteMatcher("test@ads")
	require.NoError(t, err)
	assert.True(t, withAttr.ApplyDomain("a.new.example"))
	assert.False(t, withAttr.ApplyDomain("a.old.example"))

	// The matcher itself is stored and does not need the file.
	again, err := geodata.LoadGeoSiteMatcher("test")
	require.NoError(t, err)
	assert.Same(t, matcher, again)
	assert.True(t, matcher.ApplyDomain("a.old.example"))
}

func TestGeoSiteMissingListIsNotStored(t *testing.T) {
	setHome(t)
	writeGeoSite(t, site("OTHER", "a.example"))
	_, err := geodata.LoadGeoSiteMatcher("test")
	require.Error(t, err)

	writeGeoSite(t, site("TEST", "b.example"))
	matcher, err := geodata.LoadGeoSiteMatcher("test")
	require.NoError(t, err)
	assert.True(t, matcher.ApplyDomain("b.example"))
}

func TestGeoSiteConcurrentLoads(t *testing.T) {
	setHome(t)
	writeGeoSite(t, site("TEST", "a.example", "b.example"))

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		name := "test"
		if i%2 == 1 {
			name = "test@ads"
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			matcher, err := geodata.LoadGeoSiteMatcher(name)
			if assert.NoError(t, err) {
				assert.Equal(t, 2, matcher.Count())
				assert.True(t, matcher.ApplyDomain("x.b.example"))
			}
		}()
	}
	wg.Wait()
}

// Connections that asked for the list together all got the failure of one load: it must not outlive them.
func TestGeoDataSharedFailureIsNotStored(t *testing.T) {
	loads := map[string]func(string) error{
		"geosite": func(name string) error { _, err := geodata.LoadGeoSiteMatcher(name); return err },
		"geoip":   func(name string) error { _, err := geodata.LoadGeoIPMatcher(name); return err },
	}
	for kind, load := range loads {
		t.Run(kind, func(t *testing.T) {
			setHome(t)
			geodata.ClearGeoIPCache()
			t.Cleanup(geodata.ClearGeoIPCache)
			names := make([]string, 50)
			for i := range names {
				names[i] = fmt.Sprintf("test%d", i)
			}
			for _, name := range names {
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := 0; i < 64; i++ {
					wg.Add(1)
					go func(name string) {
						defer wg.Done()
						<-start
						assert.Error(t, load(name))
					}(name)
				}
				close(start)
				wg.Wait()
			}

			var sites []*router.GeoSite
			var ips router.GeoIPList
			for _, name := range names {
				sites = append(sites, site(name, "a.example"))
				ips.Entry = append(ips.Entry, &router.GeoIP{CountryCode: name, Cidr: []*router.CIDR{{Ip: []byte{192, 0, 2, 0}, Prefix: 24}}})
			}
			writeGeoSite(t, sites...)
			data, err := proto.Marshal(&ips)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(C.Path.HomeDir(), "GeoIP.dat"), data, 0o644))
			for _, name := range names {
				assert.NoError(t, load(name), name)
			}
		})
	}
}
