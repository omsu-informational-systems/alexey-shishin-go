package ids_test

import (
	"regexp"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
)

var uuidV4Pattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestNewV4FormatAndUniqueness(t *testing.T) {
	t.Parallel()

	a := ids.NewV4()
	b := ids.NewV4()

	if !uuidV4Pattern.MatchString(a) {
		t.Fatalf("expected UUIDv4 format, got %q", a)
	}

	if a == b {
		t.Fatalf("expected two distinct UUIDs, got the same value %q twice", a)
	}
}

func TestSystemSourceNewIDReturnsUUIDv4(t *testing.T) {
	t.Parallel()

	got := ids.SystemSource{}.NewID()
	if !uuidV4Pattern.MatchString(got) {
		t.Fatalf("expected UUIDv4 format, got %q", got)
	}
}
