package geodata

import (
	"os"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

// hasIntactGeoSiteList reports whether the memconservative loader can read the list with this name; the other
// lists are only checked to be whole. It is many times faster than loading the "cn" list. False is
// not a verdict: the loader also takes files that are laid out in another way.
func hasIntactGeoSiteList(path, name string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	found := false
	whole := eachField(data, func(num protowire.Number, list []byte) bool {
		if num != 1 {
			return false
		}
		if found {
			return true
		}
		// the name comes first, the loaders look for it there
		first, typ, n := protowire.ConsumeTag(list)
		if n < 0 || first != 1 || typ != protowire.BytesType {
			return false
		}
		if listName, n := protowire.ConsumeBytes(list[n:]); n < 0 {
			return false
		} else if !strings.EqualFold(string(listName), name) {
			return true
		}
		found = isIntactGeoSiteList(list)
		return found
	})
	return whole && found
}

func isIntactGeoSiteList(list []byte) bool {
	return eachField(list, func(num protowire.Number, domain []byte) bool {
		switch num {
		case 1: // name
			return utf8.Valid(domain)
		case 2:
			hasValue := false
			return eachField(domain, func(num protowire.Number, value []byte) bool {
				switch num {
				case 1: // type
					return value == nil
				case 2:
					hasValue = len(value) > 0
					return utf8.Valid(value)
				case 3: // attribute
					return eachField(value, func(num protowire.Number, key []byte) bool {
						return num != 1 || utf8.Valid(key)
					})
				}
				return false
			}) && hasValue
		}
		return false
	})
}

// eachField calls fn for the fields of the message, with nil for a number, until it returns false.
// It returns true if the message is whole and fn took all the fields.
func eachField(message []byte, fn func(num protowire.Number, value []byte) bool) bool {
	for len(message) > 0 {
		num, typ, n := protowire.ConsumeTag(message)
		if n < 0 {
			return false
		}
		message = message[n:]
		var value []byte
		switch typ {
		case protowire.BytesType:
			value, n = protowire.ConsumeBytes(message)
		case protowire.VarintType:
			_, n = protowire.ConsumeVarint(message)
		default:
			return false
		}
		if n < 0 || !fn(num, value) {
			return false
		}
		message = message[n:]
	}
	return true
}
