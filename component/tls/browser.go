package tls

import (
	utls "github.com/metacubex/utls"
)

const (
	Chrome  = "chrome"
	Edge    = "edge" // отличается от Chrome только заголовками
	Firefox = "firefox"
	Safari  = "safari"
)

// BrowserOf возвращает браузер, чьему ClientHello подражает отпечаток. Без отпечатка — Chrome.
func BrowserOf(clientFingerprint string) string {
	if id, ok := GetFingerprint(clientFingerprint); ok {
		switch id.Client {
		case utls.HelloFirefox_Auto.Client:
			return Firefox
		case utls.HelloEdge_Auto.Client:
			return Edge
		case utls.HelloSafari_Auto.Client, utls.HelloIOS_Auto.Client:
			return Safari
		}
	}
	return Chrome
}
