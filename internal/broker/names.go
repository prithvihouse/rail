package broker

import (
	"fmt"
	"regexp"
	"strings"
)

// publicName is the rule for client-chosen topic and group names. It can't
// start with '_' (so never collides with internal "__" names) and never
// contains '/' or '~' (so it is always safe as a single path element and
// can't forge a DLQ name).
var publicName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

const dlqPrefix = "__dlq."

// ValidatePublicName checks a client-chosen topic or group name. It must be
// called before the name is used to build any file path.
func ValidatePublicName(kind, name string) error {
	if !publicName.MatchString(name) || strings.Contains(name, "..") {
		return fmt.Errorf("%w: %s name %q must match %s and not contain \"..\"",
			ErrInvalidArgument, kind, name, publicName)
	}
	return nil
}

// DLQName returns the dead-letter topic for (topic, group). Both parts are
// already-validated public names, and '~' is never allowed in them, so the
// result can't collide with another pair or with a public topic.
func DLQName(topic, group string) string {
	return dlqPrefix + topic + "~" + group
}

// isInternalName reports whether name is a well-formed internal topic name.
// Internal names are checked by their own rule: they are only ever built by
// the broker from validated parts, but they also arrive from clients (Read,
// Consume) and from directory names on disk.
func isInternalName(name string) bool {
	rest, ok := strings.CutPrefix(name, dlqPrefix)
	if !ok {
		return false
	}
	topic, group, ok := strings.Cut(rest, "~")
	return ok &&
		ValidatePublicName("topic", topic) == nil &&
		ValidatePublicName("group", group) == nil
}

// validateTopic accepts public and internal topic names.
func validateTopic(name string) (internal bool, err error) {
	if isInternalName(name) {
		return true, nil
	}
	return false, ValidatePublicName("topic", name)
}
