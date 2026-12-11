package execution

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEmbeddableWithoutGoEthereumCrypto fails when a package erigone embeds links go-ethereum's
// crypto, whose cgo secp256k1 symbols collide with Erigon's at link time.
func TestEmbeddableWithoutGoEthereumCrypto(t *testing.T) {
	out, err := exec.Command("go", "list", "-tags", "embedded", "-deps", "github.com/ethpandaops/execution-processor/pkg/...").CombinedOutput()
	require.NoError(t, err, string(out))

	for _, pkg := range strings.Fields(string(out)) {
		require.False(t, strings.HasPrefix(pkg, "github.com/ethereum/go-ethereum/crypto"), "a pkg/ package depends on %s", pkg)
	}
}
