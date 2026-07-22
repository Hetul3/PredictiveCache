package scripts

import (
	"os"
	"strings"
	"testing"
)

func TestPostgresScriptsUsePortableTemporaryDirectory(t *testing.T) {
	t.Parallel()

	scripts := []string{
		"run-demo.sh",
		"run-benchbase-twitter.sh",
		"test-postgres-integration.sh",
	}
	for _, name := range scripts {
		name := name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			contents, err := os.ReadFile(name)
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			script := string(contents)
			if strings.Contains(script, "/private/tmp") {
				t.Fatalf("%s hard-codes macOS-only /private/tmp", name)
			}
			if !strings.Contains(script, `pcache_tmp_root="${PCACHE_TMPDIR:-/tmp}"`) {
				t.Fatalf("%s does not use the portable PCACHE_TMPDIR fallback", name)
			}
		})
	}
}
