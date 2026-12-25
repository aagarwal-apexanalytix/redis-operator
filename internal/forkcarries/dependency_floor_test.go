// Package forkcarries pins the fork's own changes that no other test would miss, so that a rebase
// onto a newer upstream cannot drop them unnoticed.
package forkcarries

import (
	"os"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/version"
)

// TestDependencyFloor keeps the versions of #13, which fix open CVEs. A newer version is fine, an
// older one is not.
func TestDependencyFloor(t *testing.T) {
	raw, err := os.ReadFile("../../go.mod")
	require.NoError(t, err)
	for module, floor := range map[string]string{
		"google.golang.org/grpc":       "v1.83.2",
		"github.com/gorilla/websocket": "v1.5.3",
	} {
		found := regexp.MustCompile(`(?m)^\s*(?:require\s+)?` + regexp.QuoteMeta(module) + `\s+(v\S+)`).FindSubmatch(raw)
		if found == nil {
			continue // no longer a dependency
		}
		got, err := version.ParseSemantic(string(found[1]))
		require.NoError(t, err)
		assert.Truef(t, got.AtLeast(version.MustParseSemantic(floor)), "%s is %s, the fork needs at least %s", module, found[1], floor)
	}
}
