package vision

const recordHeaderLen = 5

// recordTracker tells where the records of the inner TLS stream end, the ones cut
// between writes included.
type recordTracker struct {
	kind   byte
	left   int // bytes of the record yet to come
	header []byte
}

// advance takes the next bytes of the stream and returns how many of them end
// with a whole application data record: 0 if none do, or if a handshake or a
// ChangeCipherSpec goes along. After bytes that are not TLS a record is expected
// to start with the next call.
func (t *recordTracker) advance(b []byte) (end int) {
	handshake := false
	for pos := 0; pos < len(b); {
		if t.left == 0 {
			n := recordHeaderLen - len(t.header)
			if n > len(b)-pos {
				n = len(b) - pos
			}
			t.header = append(t.header, b[pos:pos+n]...)
			pos += n
			if len(t.header) < recordHeaderLen {
				break
			}
			kind, length, ok := parseRecordHeader(t.header)
			t.header = t.header[:0]
			if !ok {
				*t = recordTracker{}
				return 0
			}
			t.kind, t.left = kind, length
		}
		n := len(b) - pos
		if n > t.left {
			n = t.left
		}
		pos += n
		t.left -= n
		if t.kind != tlsApplicationDataStart[0] {
			handshake = true
		} else if t.left == 0 {
			end = pos
		}
	}
	if handshake {
		return 0
	}
	return end
}

func parseRecordHeader(h []byte) (kind byte, length int, ok bool) {
	const maxRecord = 1<<14 + 2048 // RFC 5246, 6.2.3
	length = int(h[3])<<8 | int(h[4])
	return h[0], length, h[0] >= 0x14 && h[0] <= 0x18 && h[1] == 3 && length > 0 && length <= maxRecord
}
