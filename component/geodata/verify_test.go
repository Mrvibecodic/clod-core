package geodata_test

import (
	"math/rand"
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

func TestVerifyGeoSiteDoesNotBuildCN(t *testing.T) {
	setHome(t)
	C.Path.GeoSite()
	writeGeoSite(t, site("AAA", "a.example"), site("CN", "old.example"), site("TEST", "b.example"))
	require.NoError(t, geodata.Verify(C.GeositeName))

	writeGeoSite(t, site("CN", "new.example"))
	matcher, err := geodata.LoadGeoSiteMatcher("cn")
	require.NoError(t, err)
	assert.True(t, matcher.ApplyDomain("new.example"))
}

func TestVerifyGeoSiteRejects(t *testing.T) {
	list := func(sites ...*router.GeoSite) []byte {
		data, err := proto.Marshal(&router.GeoSiteList{Entry: sites})
		require.NoError(t, err)
		return data
	}
	whole := list(site("AAA", "a.example"), site("CN", "cn.example"))
	for name, data := range map[string][]byte{
		"empty":         {},
		"not a dat":     []byte("<html>404</html>"),
		"no cn":         list(site("AAA", "a.example")),
		"cut before cn": whole[:len(list(site("AAA", "a.example")))],
		"cut in cn":     whole[:len(whole)-3],
	} {
		t.Run(name, func(t *testing.T) {
			setHome(t)
			require.NoError(t, os.WriteFile(filepath.Join(C.Path.HomeDir(), C.GeositeName), data, 0o644))
			assert.Error(t, geodata.Verify(C.GeositeName))
		})
	}
}

// Whatever is wrong with the file, the quick check must not accept what the loader does not.
func TestIntactGeoSiteListIsDecoded(t *testing.T) {
	setHome(t)
	whole, err := proto.Marshal(&router.GeoSiteList{Entry: []*router.GeoSite{
		site("AAA", "a.example", "b.example"),
		site("CN", "cn.example", "пример.example", "c.example"),
		site("ZZZ", "z.example"),
	}})
	require.NoError(t, err)
	path := filepath.Join(C.Path.HomeDir(), C.GeositeName)
	random := rand.New(rand.NewSource(1))
	accepted := 0
	for i := 0; i < 5000; i++ {
		data := append([]byte{}, whole...)
		switch at := random.Intn(len(data)); i % 4 {
		case 0:
			data[at] = byte(random.Intn(256))
		case 1:
			data = data[:at]
		case 2: // a lost block
			for j := at; j < len(data) && j < at+1+random.Intn(40); j++ {
				data[j] = 0
			}
		case 3:
			data = append(data[:at], data[at+random.Intn(len(data)-at):]...)
		}
		require.NoError(t, os.WriteFile(path, data, 0o644))
		if !geodata.HasIntactGeoSiteList(path, "CN") {
			continue
		}
		accepted++
		loader, err := geodata.GetGeoDataLoader("memconservative")
		require.NoError(t, err)
		_, err = loader.LoadGeoSite("cn")
		require.NoError(t, err, "%x", data)
	}
	assert.NotZero(t, accepted)
}
