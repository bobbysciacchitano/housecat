// Package version is which build this is.
package version

import "runtime/debug"

// Version is the commit or tag it was built from, which the image and make build set. Otherwise it is what Go recorded, which is a tag for
// go install, and dev if there is nothing.
var Version = "dev"

func init() {
	if info, ok := debug.ReadBuildInfo(); ok {
		Version = pick(Version, info.Main.Version)
	}
}

func pick(set, recorded string) string {
	if set != "dev" || recorded == "" || recorded == "(devel)" {
		return set
	}
	return recorded
}
