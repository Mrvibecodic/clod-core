package vision

import (
	"bytes"
	"testing"

	"github.com/metacubex/mihomo/common/buf"
)

// The padding must not carry what the pooled buffer held before.
func TestApplyPaddingIsZeroed(t *testing.T) {
	for _, paddingTLS := range []bool{true, false} {
		for i := 0; i < 50; i++ {
			raw := bytes.Repeat([]byte{0xAA}, 4096)
			buffer := buf.With(raw)
			buffer.Resize(PaddingHeaderLen, 0)
			payload := []byte("payload")
			_, _ = buffer.Write(payload)
			ApplyPadding(buffer, commandPaddingContinue, nil, paddingTLS)

			b := buffer.Bytes()
			contentLen := int(b[1])<<8 | int(b[2])
			paddingLen := int(b[3])<<8 | int(b[4])
			body := b[5:]
			if !bytes.Equal(body[:contentLen], payload) || len(body) != contentLen+paddingLen {
				t.Fatalf("content %q, %d bytes in all, padding %d", body[:contentLen], len(body), paddingLen)
			}
			if rest := bytes.TrimLeft(body[contentLen:], "\x00"); len(rest) != 0 {
				t.Fatalf("the padding holds %d bytes of an old buffer", len(rest))
			}
		}
	}
}
