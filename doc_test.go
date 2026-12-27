package herdless_test

import (
	"runtime/debug"
	"testing"

	// Import the root as a consumer would, before it exports any identifiers.
	_ "github.com/Indrasuthar07/herdless"
)

func TestRootModulePath(t *testing.T) {
	const want = "github.com/Indrasuthar07/herdless"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("test binary has no Go build information")
	}
	if got := info.Main.Path; got != want {
		t.Fatalf("module path = %q, want %q", got, want)
	}
}
