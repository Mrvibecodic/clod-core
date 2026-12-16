package geodata_test

import (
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
