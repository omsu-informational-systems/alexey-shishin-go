package config

import (
	"fmt"
	"regexp"
)

const (
	semverNumeric       = `0|[1-9]\d*`
	semverPrereleaseID  = `0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*`
	semverBuildID       = `[0-9a-zA-Z-]+`
	semverCore          = `(?:` + semverNumeric + `)\.(?:` + semverNumeric + `)\.(?:` + semverNumeric + `)`
	semverPrerelease    = `(?:-(?:` + semverPrereleaseID + `)(?:\.(?:` + semverPrereleaseID + `))*)?`
	semverBuild         = `(?:\+` + semverBuildID + `(?:\.` + semverBuildID + `)*)?`
	semverPattern       = `^` + semverCore + semverPrerelease + semverBuild + `$`
	serviceVersionEnvID = "SERVICE_VERSION"
)

func loadServiceVersion(lookup lookupFunc) (string, error) {
	version := trimmedEnvOr(lookup, serviceVersionEnvID, defaultServiceVersion)

	if !regexp.MustCompile(semverPattern).MatchString(version) {
		return "", fmt.Errorf(
			"config: environment variable %s must be a SemVer 2.0.0 version like 1.2.3, got %q",
			serviceVersionEnvID, version,
		)
	}

	return version, nil
}
