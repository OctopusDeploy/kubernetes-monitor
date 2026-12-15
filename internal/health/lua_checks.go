package health

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// LuaCheck is a user-defined Lua health check for one group/kind.
type LuaCheck struct {
	// Name identifies the check. It breaks ties between checks of equal specificity: the name that sorts first wins.
	Name  string
	Group string
	Kind  string
	// Version restricts the check to one version of the group/kind. Empty applies it to every version.
	Version string
	Script  string
}

// LuaChecks is an immutable index of user-defined Lua health checks, so it can be shared between goroutines.
// A nil *LuaChecks is valid and holds no checks.
type LuaChecks struct {
	// Each slice holds at most one check per version, including the version-less one.
	byGroupKind map[schema.GroupKind][]LuaCheck
}

// NewLuaChecks indexes checks. Where several checks target the same group, kind and version, the one whose
// name sorts first is kept and the others are returned as ignored. It returns nil when there are no checks.
func NewLuaChecks(checks []LuaCheck) (luaChecks *LuaChecks, ignored []LuaCheck) {
	if len(checks) == 0 {
		return nil, nil
	}

	byGroupKind := make(map[schema.GroupKind][]LuaCheck, len(checks))
	for _, check := range checks {
		groupKind := schema.GroupKind{Group: check.Group, Kind: check.Kind}
		forGroupKind := byGroupKind[groupKind]

		existing := -1
		for i := range forGroupKind {
			if forGroupKind[i].Version == check.Version {
				existing = i
				break
			}
		}

		switch {
		case existing < 0:
			byGroupKind[groupKind] = append(forGroupKind, check)
		case check.Name < forGroupKind[existing].Name:
			ignored = append(ignored, forGroupKind[existing])
			forGroupKind[existing] = check
		default:
			ignored = append(ignored, check)
		}
	}

	return &LuaChecks{byGroupKind: byGroupKind}, ignored
}

// Script returns the Lua script that applies to gvk. A check for exactly gvk's version beats a version-less
// check, and a check for another version never applies.
func (c *LuaChecks) Script(gvk schema.GroupVersionKind) (string, bool) {
	if c == nil {
		return "", false
	}

	forGroupKind := c.byGroupKind[schema.GroupKind{Group: gvk.Group, Kind: gvk.Kind}]
	anyVersion := -1
	for i := range forGroupKind {
		switch forGroupKind[i].Version {
		case gvk.Version:
			// A resource always has a version, so this is never the version-less check
			return forGroupKind[i].Script, true
		case "":
			anyVersion = i
		}
	}

	if anyVersion < 0 {
		return "", false
	}
	return forGroupKind[anyVersion].Script, true
}
