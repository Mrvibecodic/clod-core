package executor

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	RP "github.com/metacubex/mihomo/rules/provider"
	"github.com/metacubex/mihomo/tunnel"

	"golang.org/x/exp/slices"
)

var _ rulePreloader = (*RP.RuleSetProvider)(nil)

type ruleSetStub struct {
	name      string
	behavior  P.RuleBehavior
	preloaded []tunnel.TunnelStatus
	loaded    []tunnel.TunnelStatus
}

func (r *ruleSetStub) Name() string                              { return r.name }
func (r *ruleSetStub) VehicleType() P.VehicleType                { return P.HTTP }
func (r *ruleSetStub) Type() P.ProviderType                      { return P.Rule }
func (r *ruleSetStub) Update() error                             { return nil }
func (r *ruleSetStub) Behavior() P.RuleBehavior                  { return r.behavior }
func (r *ruleSetStub) Count() int                                { return 0 }
func (r *ruleSetStub) Match(*C.Metadata, C.RuleMatchHelper) bool { return false }
func (r *ruleSetStub) Strategy() any                             { return nil }
func (r *ruleSetStub) Preload()                                  { r.preloaded = append(r.preloaded, tunnel.Status()) }
func (r *ruleSetStub) Initial() error {
	r.loaded = append(r.loaded, tunnel.Status())
	return nil
}

// Domain and IP sets are parsed before a running tunnel stops taking
// connections, and every set is put in place while it does. The first config
// has no connections to spare and comes up without the extra step.
func TestApplyConfigParsesRuleSetsBeforeTheSuspension(t *testing.T) {
	home := C.Path.HomeDir()
	C.SetHomeDir(t.TempDir())
	t.Cleanup(func() { C.SetHomeDir(home) })

	for _, c := range []struct {
		status   tunnel.TunnelStatus
		behavior P.RuleBehavior
		want     []tunnel.TunnelStatus
	}{
		{tunnel.Running, P.Domain, []tunnel.TunnelStatus{tunnel.Running}},
		{tunnel.Running, P.IPCIDR, []tunnel.TunnelStatus{tunnel.Running}},
		{tunnel.Running, P.Classical, nil},
		{tunnel.Suspend, P.Domain, nil},
	} {
		t.Run(c.status.String()+"/"+c.behavior.String(), func(t *testing.T) {
			cfg, err := ParseWithBytes([]byte("profile:\n  store-selected: false\nrules:\n  - MATCH,DIRECT\n"))
			if err != nil {
				t.Fatal(err)
			}
			set := &ruleSetStub{name: "set", behavior: c.behavior}
			cfg.RuleProviders = map[string]P.RuleProvider{set.name: set}

			if c.status == tunnel.Running {
				tunnel.OnRunning()
			} else {
				tunnel.OnSuspend()
			}
			ApplyConfig(cfg, true)

			if !slices.Equal(set.preloaded, c.want) {
				t.Errorf("разобран заранее при туннеле %v, а не %v", set.preloaded, c.want)
			}
			if !slices.Equal(set.loaded, []tunnel.TunnelStatus{tunnel.Inner}) {
				t.Errorf("загружен при туннеле %v, а не один раз при %s", set.loaded, tunnel.Inner)
			}
		})
	}
}

type closingProvider struct {
	P.ProxyProvider
	closed int
}

func (p *closingProvider) Close() error {
	p.closed++
	return nil
}

func TestAReloadClosesTheProvidersItReplaces(t *testing.T) {
	kept, replaced := &closingProvider{}, &closingProvider{}
	updateProxies(nil, map[string]P.ProxyProvider{"kept": kept, "replaced": replaced})
	updateProxies(nil, map[string]P.ProxyProvider{"kept": kept, "replaced": &closingProvider{}})
	if kept.closed != 0 || replaced.closed != 1 {
		t.Fatalf("closed: kept %d, replaced %d", kept.closed, replaced.closed)
	}
	updateProxies(nil, nil)
}
