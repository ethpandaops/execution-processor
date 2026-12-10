package execution

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeepPrecompileInput(t *testing.T) {
	modexp := Address{19: 0x05}

	// header returns modexp's 96 bytes of base, exponent and modulus lengths.
	header := func(b, e, m uint64) []byte {
		h := make([]byte, 96)
		binary.BigEndian.PutUint64(h[24:], b)
		binary.BigEndian.PutUint64(h[56:], e)
		binary.BigEndian.PutUint64(h[88:], m)

		return h
	}

	t.Run("keeps what modexp reads, not trailing bytes", func(t *testing.T) {
		input := append(header(2, 1, 3), bytes.Repeat([]byte{0xab}, 3000)...)

		require.Equal(t, input[:96+2+1+3], KeepPrecompileInput(modexp, input))
	})

	t.Run("keeps a short input whole", func(t *testing.T) {
		input := append(header(0, 0, 32), 0x01, 0x02)

		require.Equal(t, input, KeepPrecompileInput(modexp, input))
	})

	t.Run("zero lengths keep only the header", func(t *testing.T) {
		input := append(header(0, 0, 0), make([]byte, 3072)...)

		require.Equal(t, input[:96], KeepPrecompileInput(modexp, input))
	})

	t.Run("caps each length at 1024 bytes", func(t *testing.T) {
		huge := header(0, 1, 1)
		huge[0] = 0x01 // a base length of 2^248
		input := append(huge, bytes.Repeat([]byte{0xab}, 5000)...)

		require.Len(t, KeepPrecompileInput(modexp, input), 96+1024+1+1)

		input = append(header(1024, 1024, 1024), bytes.Repeat([]byte{0xcd}, 4000)...)
		require.Len(t, KeepPrecompileInput(modexp, input), MaxKeptPrecompileInput)

		input = append(header(1025, 0, 0), bytes.Repeat([]byte{0xcd}, 4000)...)
		require.Len(t, KeepPrecompileInput(modexp, input), 96+1024)
	})

	t.Run("reads lengths past the end of a short header as zero", func(t *testing.T) {
		input := header(0, 0, 0)[:40]
		input[31] = 5

		require.Equal(t, input, KeepPrecompileInput(modexp, input))
	})

	t.Run("copies the input", func(t *testing.T) {
		input := append(header(1, 0, 1), 0x07, 0x09)
		kept := KeepPrecompileInput(modexp, input)

		input[96] = 0x00

		assert.Equal(t, byte(0x07), kept[96], "the kept input must not alias the caller's buffer")
	})

	t.Run("empty modexp input is kept, other precompiles keep nothing", func(t *testing.T) {
		empty := KeepPrecompileInput(modexp, nil)
		assert.NotNil(t, empty)
		assert.Empty(t, empty)

		assert.Nil(t, KeepPrecompileInput(Address{19: 0x01}, header(1, 1, 1)))
		assert.Nil(t, KeepPrecompileInput(Address{18: 0x01, 19: 0x05}, header(1, 1, 1)))
	})
}
