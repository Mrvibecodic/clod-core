package tls

import (
	"crypto/rand"
	"encoding/hex"
	"net"
	"strings"

	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/randv2"
	utls "github.com/metacubex/utls"
	"golang.org/x/exp/slices"
)

var (
	helloChrome155  = UClientHelloID{Client: utls.HelloChrome_133.Client, Version: "155"}
	helloFirefox156 = UClientHelloID{Client: utls.HelloFirefox_148.Client, Version: "156"}
	helloEdge159    = UClientHelloID{Client: utls.HelloEdge_Auto.Client, Version: "159"}
)

type helloUpdate struct {
	base   UClientHelloID
	update func(*utls.ClientHelloSpec)
}

var helloUpdates = map[UClientHelloID]helloUpdate{
	helloChrome155:  {utls.HelloChrome_133, updateChrome155},
	helloFirefox156: {utls.HelloFirefox_148, updateFirefox156},
	helloEdge159:    {utls.HelloChrome_133, updateEdge159},
}

func UClient(c net.Conn, config *utls.Config, fingerprint UClientHelloID) *UConn {
	if hello, ok := helloUpdates[fingerprint]; ok {
		spec, err := utls.UTLSIdToSpec(hello.base)
		if err == nil {
			hello.update(&spec)
			if config == nil {
				config = &utls.Config{}
			}
			config.PreferSkipResumptionOnNilExtension = true
			uConn := utls.UClient(c, config, utls.HelloCustom)
			if err = uConn.ApplyPreset(&spec); err == nil {
				return uConn
			}
		}
		log.Debugln("[TLS] %s %s hello: %v", fingerprint.Client, fingerprint.Version, err)
		fingerprint = hello.base
	}
	return utls.UClient(c, config, fingerprint)
}

// QuietClose действует только для отпечатков браузеров на Chromium.
func QuietClose(conn *UConn, fingerprint UClientHelloID) {
	switch fingerprint.Client {
	case utls.HelloChrome_Auto.Client, utls.HelloEdge_Auto.Client, utls.Hello360_Auto.Client, utls.HelloQQ_Auto.Client:
		N.QuietClose(conn)
	}
}

func fingerprintSpec(fingerprint UClientHelloID) (utls.ClientHelloSpec, error) {
	if hello, ok := helloUpdates[fingerprint]; ok {
		spec, err := utls.UTLSIdToSpec(hello.base)
		if err != nil {
			return spec, err
		}
		hello.update(&spec)
		return spec, nil
	}
	return utls.UTLSIdToSpec(fingerprint)
}

func uClientOffering(c net.Conn, config *utls.Config, fingerprint UClientHelloID, session *utls.ClientSessionState) *UConn {
	if fingerprint != helloFirefox156 || session == nil {
		return UClient(c, config, fingerprint)
	}
	name := serverNameExtension(config.ServerName)
	pskLen, ok := pskExtensionLen(session)
	if name == "" || !ok {
		return UClient(c, config, fingerprint)
	}
	spec, err := fingerprintSpec(fingerprint)
	if err == nil {
		resumeFirefox156(&spec, len(name), pskLen)
		config.PreferSkipResumptionOnNilExtension = true
		uConn := utls.UClient(c, config, utls.HelloCustom)
		if err = uConn.ApplyPreset(&spec); err == nil {
			return uConn
		}
	}
	log.Debugln("[TLS] %s %s resumption hello: %v", fingerprint.Client, fingerprint.Version, err)
	return UClient(c, config, fingerprint)
}

const (
	nssInnerHelloLen = 117
	nssServerNamePad = 100
)

func resumeFirefox156(spec *utls.ClientHelloSpec, serverNameLen, pskLen int) {
	extensions := make([]utls.TLSExtension, 0, len(spec.Extensions))
	for _, ext := range spec.Extensions {
		switch ext := ext.(type) {
		case utls.ISessionTicketExtension:
			continue
		case *utls.GREASEEncryptedClientHelloExtension:
			inner := nssInnerHelloLen + serverNameLen + pskLen
			if serverNameLen < nssServerNamePad {
				inner = nssInnerHelloLen + nssServerNamePad + pskLen
			}
			padded := (inner + 31) / 32 * 32
			if padded > 0xffff/32*32 {
				padded = 0xffff / 32 * 32
			}
			ext.CandidatePayloadLens = []uint16{uint16(padded)}
		}
		extensions = append(extensions, ext)
	}
	spec.Extensions = extensions
}

func serverNameExtension(name string) string {
	host := name
	if len(host) > 0 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}
	if i := strings.LastIndex(host, "%"); i > 0 {
		host = host[:i]
	}
	if net.ParseIP(host) != nil {
		return ""
	}
	return strings.TrimRight(name, ".")
}

const extensionTrustAnchors = 0xca34

var chromeTrustAnchors = func() []byte {
	data, err := hex.DecodeString("00b8" +
		"0582df1302010582df1302060582df13020d0582df13020e0582df13020f0582df1302120582df1302130582df130214" +
		"08839a648c9b2d010708839a648c9b2d010808839a648c9b2d010908839a648c9b2d010a08839a648c9b2d010b" +
		"08839a648c9b2d010c08839a648c9b2d010d08839a648c9b2d011208839a648c9b2d0113" +
		"04d679090104d679090404d679090504d679090604d679090704d679090804d679090a04d679090b04d679090c04d679090d04d679090f")
	if err != nil {
		panic(err)
	}
	return data
}()

func updateChrome155(spec *utls.ClientHelloSpec) {
	updateChromium(spec, &utls.GenericExtension{Id: extensionTrustAnchors, Data: chromeTrustAnchors})
}

// updateEdge159: Edge отличается от Chrome только тем, что не шлёт trust_anchors.
func updateEdge159(spec *utls.ClientHelloSpec) {
	updateChromium(spec)
}

func updateChromium(spec *utls.ClientHelloSpec, extra ...utls.TLSExtension) {
	for _, ext := range spec.Extensions {
		if algorithms, ok := ext.(*utls.SignatureAlgorithmsExtension); ok {
			grease := utls.SignatureScheme(0x0a0a + 0x1010*randv2.IntN(16))
			algorithms.SupportedSignatureAlgorithms = append(
				[]utls.SignatureScheme{grease, 0x0904, 0x0905, 0x0906},
				algorithms.SupportedSignatureAlgorithms...,
			)
		}
	}
	extensions := slices.Insert(spec.Extensions, len(spec.Extensions)-1, extra...)
	randv2.Shuffle(len(extensions)-2, func(i, j int) {
		extensions[i+1], extensions[j+1] = extensions[j+1], extensions[i+1]
	})
	spec.Extensions = extensions
}

func updateFirefox156(spec *utls.ClientHelloSpec) {
	spec.CipherSuites = slices.DeleteFunc(spec.CipherSuites, func(suite uint16) bool {
		return suite == utls.TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA || suite == utls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA
	})
	extensions := make([]utls.TLSExtension, 0, len(spec.Extensions)+2)
	for _, ext := range spec.Extensions {
		extensions = append(extensions, ext)
		switch ext := ext.(type) {
		case *utls.SupportedCurvesExtension:
			ext.Curves = slices.DeleteFunc(ext.Curves, func(curve utls.CurveID) bool {
				return curve == 0x0100 || curve == 0x0101
			})
		case *utls.SupportedPointsExtension:
			extensions = append(extensions, &utls.SessionTicketExtension{})
		case *utls.SignatureAlgorithmsExtension:
			extensions = append(extensions, &utls.PSKKeyExchangeModesExtension{Modes: []uint8{utls.PskModeDHE}})
		case *utls.GREASEEncryptedClientHelloExtension:
			ext.CandidatePayloadLens = []uint16{224}
			key := make([]byte, 32)
			if _, err := rand.Read(key); err == nil {
				ext.EncapsulatedKey = key
			}
		}
	}
	spec.Extensions = extensions
}
