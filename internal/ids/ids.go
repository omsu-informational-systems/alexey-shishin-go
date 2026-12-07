package ids

import (
	"crypto/rand"
	"fmt"
)

func NewV4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("ids: read random bytes for uuid: %v", err))
	}

	const (
		versionMask = 0x0f
		version4    = 0x40
		variantMask = 0x3f
		variantRFC  = 0x80
	)

	b[6] = (b[6] & versionMask) | version4
	b[8] = (b[8] & variantMask) | variantRFC

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

type SystemSource struct{}

func (SystemSource) NewID() string {
	return NewV4()
}
