package strategy

import (
	"crypto/sha256"
	"fmt"
)

const (
	uuidVersion4       = 0x40
	uuidVariant10      = 0x80
	uuidVersionNibble  = 0x0f
	uuidVariantSixBits = 0x3f
)

func deterministicID(candleEventID, accountID, strategyID, salt string) string {
	sum := sha256.Sum256([]byte(candleEventID + "|" + accountID + "|" + strategyID + "|" + salt))
	b := sum[:16]
	b[6] = (b[6] & uuidVersionNibble) | uuidVersion4
	b[8] = (b[8] & uuidVariantSixBits) | uuidVariant10

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
