package broker

import (
	"errors"
	"strings"
	"testing"
)

func TestValidatePublicName(t *testing.T) {
	tests := []struct {
		name string
		ok   bool
	}{
		{"orders", true},
		{"a", true},
		{"0", true},
		{"pay.events_v2-x", true},
		{strings.Repeat("a", 64), true},
		{strings.Repeat("a", 65), false},
		{"", false},
		{"Orders", false},
		{"_x", false},
		{"__dlq.a~b", false},
		{".hidden", false},
		{"-x", false},
		{"a..b", false},
		{"a/b", false},
		{"../etc", false},
		{"a~b", false},
		{"a b", false},
		{"ünï", false},
	}
	for _, tc := range tests {
		err := ValidatePublicName("topic", tc.name)
		if (err == nil) != tc.ok {
			t.Errorf("ValidatePublicName(%q) = %v, want ok=%v", tc.name, err, tc.ok)
		}
		if err != nil && !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("error for %q is not ErrInvalidArgument", tc.name)
		}
	}
}

func TestInternalNames(t *testing.T) {
	if got := DLQName("orders", "billing"); got != "__dlq.orders~billing" {
		t.Fatalf("DLQName = %q", got)
	}
	tests := []struct {
		name     string
		internal bool
	}{
		{"__dlq.orders~billing", true},
		{"__dlq.orders", false},
		{"__dlq.orders~", false},
		{"__dlq.~g", false},
		{"__dlq.a~b~c", false},
		{"__dlq.../x~g", false},
		{"__other.a~b", false},
		{"orders", false},
	}
	for _, tc := range tests {
		if got := isInternalName(tc.name); got != tc.internal {
			t.Errorf("isInternalName(%q) = %v, want %v", tc.name, got, tc.internal)
		}
	}
}
