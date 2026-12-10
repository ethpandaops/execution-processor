package execution

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeepPrecompileInput(t *testing.T) {
	modexp := Address{19: 0x05}
	input := bytes.Repeat([]byte{0xab}, MaxKeptPrecompileInput+1)

	kept := KeepPrecompileInput(modexp, input)
	require.Equal(t, input[:MaxKeptPrecompileInput], kept)

	input[0] = 0x00

	assert.Equal(t, byte(0xab), kept[0], "the kept input must not alias the caller's buffer")

	empty := KeepPrecompileInput(modexp, nil)
	assert.NotNil(t, empty, "an empty modexp input is kept, as opposed to not kept")
	assert.Empty(t, empty)

	assert.Nil(t, KeepPrecompileInput(Address{19: 0x01}, input))
	assert.Nil(t, KeepPrecompileInput(Address{18: 0x01, 19: 0x05}, input))
}
