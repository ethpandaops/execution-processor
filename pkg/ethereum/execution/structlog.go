package execution

// TraceTransaction holds the result of a debug_traceTransaction call.
type TraceTransaction struct {
	// Gas is the post-refund gas used by this transaction (what the user pays).
	// Set by the data source from the execution result or receipt's GasUsed.
	//
	// EIP-7778 context: After EIP-7778, Ethereum splits gas accounting into:
	//   - ReceiptGasUsed (post-refund): what the user pays, stored in receipts
	//   - BlockGasUsed (pre-refund): used for block gas limit accounting
	// This field carries the receipt (post-refund) value.
	Gas         uint64  `json:"gas"`
	Failed      bool    `json:"failed"`
	ReturnValue *string `json:"returnValue"`

	// PrecompilesTraced is set by a tracer that fills StructLog.Precompile on every call into a
	// precompile of the active fork, so callers need not guess precompiles from their addresses.
	PrecompilesTraced bool `json:"precompilesTraced,omitempty"`

	// RootPrecompile is the transaction's own call when it is sent straight to a precompile of the
	// active fork, set by a tracer that traces precompiles. Such a transaction runs no opcodes.
	RootPrecompile *PrecompileCall `json:"rootPrecompile,omitempty"`

	// Amsterdam is set by a tracer that ran the transaction under Amsterdam (Glamsterdam) rules and
	// so reports its state gas (EIP-8037). It decides which fork's gas prices the trace is read with.
	Amsterdam bool `json:"amsterdam,omitempty"`

	// TopLevelGas is what an Amsterdam transaction pays on top of its intrinsic gas outside any
	// opcode: its authorizations, the account it creates, loading a delegated recipient's code,
	// the code deposit of a contract creation, and a precompile it is sent straight to. It includes
	// TopLevelStateGas and leaves out charges the transaction got back by failing.
	TopLevelGas uint64 `json:"topLevelGas,omitempty"`

	// TopLevelStateGas is the state gas (EIP-8037) in TopLevelGas.
	TopLevelStateGas uint64 `json:"topLevelStateGas,omitempty"`

	Structlogs []StructLog
}

// modexpAddress is the modexp precompile (EIP-198).
var modexpAddress = Address{19: 0x05}

// maxModexpLength is the longest base, exponent or modulus modexp accepts from Osaka (EIP-7823).
const maxModexpLength = 1024

// MaxKeptPrecompileInput is the most input bytes KeepPrecompileInput keeps: 96 bytes of lengths
// and up to 1024 bytes each of base, exponent and modulus.
const MaxKeptPrecompileInput = 96 + 3*maxModexpLength

// PrecompileCall is a CALL-family opcode's call into a precompile.
type PrecompileCall struct {
	// Success is false when the precompile failed (malformed input, out of gas) or the call
	// failed before it ran (call depth, insufficient balance). It is the precompile's own
	// outcome: a caller that later reverts does not change it. Success is not whether a check
	// passed: ecrecover (0x01) and P256VERIFY (0x100) succeed with empty output on an invalid
	// signature, and the bn254 (0x08) and BLS12-381 (0x0f) pairings succeed with a zero word when
	// the pairing check fails. KZG point evaluation (0x0a) fails on an invalid proof.
	Success bool `json:"success"`

	// GasUsed is the gas the precompile consumed: all the gas it was given when it failed, and
	// 0 when the call failed before it ran.
	GasUsed uint64 `json:"gasUsed"`

	// InputSize is the length of the call's input in bytes.
	InputSize uint32 `json:"inputSize"`

	// Input is the call's input as KeepPrecompileInput keeps it, nil when it keeps none.
	Input []byte `json:"input"`
}

// KeepPrecompileInput returns a copy of the part of a call's input to precompile addr that is
// stored, non-nil even when it is empty, and nil for every precompile but modexp (0x05). For
// modexp it is the bytes modexp reads: the 96 bytes of base, exponent and modulus lengths, then
// at most each length, each capped at 1024 bytes. A call with a length above 1024 (which fails
// from Osaka) keeps only part of what follows, so its modulus can be cut short.
func KeepPrecompileInput(addr Address, input []byte) []byte {
	if addr != modexpAddress {
		return nil
	}

	read := 96 + modexpLength(input, 0) + modexpLength(input, 1) + modexpLength(input, 2)

	kept := make([]byte, min(len(input), read))
	copy(kept, input)

	return kept
}

// modexpLength reads the nth 32-byte big-endian length of a modexp input, zero-padded past its
// end, capped at maxModexpLength.
func modexpLength(input []byte, n int) int {
	var word [32]byte

	if start := n * 32; start < len(input) {
		copy(word[:], input[start:])
	}

	for _, b := range word[:30] {
		if b != 0 {
			return maxModexpLength
		}
	}

	return min(int(word[30])<<8|int(word[31]), maxModexpLength)
}

// StructLog represents a single EVM opcode execution trace entry.
//
// This struct supports two operation modes:
//   - RPC mode: Stack is populated for CALL opcodes, CallToAddress/GasUsed computed post-hoc
//   - Embedded mode: CallToAddress/GasUsed pre-computed by tracer, Stack remains nil
//
// The embedded mode optimizations eliminate ~99% of stack-related allocations
// and remove the post-processing GasUsed computation pass.
type StructLog struct {
	// Op is the opcode name (e.g., "PUSH1", "CALL", "SSTORE").
	Op string `json:"op"`

	// Gas is the remaining gas before this opcode executes.
	Gas uint64 `json:"gas"`

	// GasCost is the static gas cost of the opcode (may differ from actual GasUsed).
	GasCost uint64 `json:"gasCost"`

	// GasUsed is the actual gas consumed by this opcode.
	// In embedded mode: pre-computed by tracer using gas difference to next opcode.
	// In RPC mode: computed post-hoc by ComputeGasUsed(), this field will be 0.
	GasUsed uint64 `json:"gasUsed,omitempty"`

	// StateGas is the part of GasUsed this opcode itself paid in state gas (EIP-8037), without its
	// child frames'. GasCost never holds it. Set by a tracer that sets TraceTransaction.Amsterdam.
	StateGas uint64 `json:"stateGas,omitempty"`

	// Depth is the call stack depth (1 = top-level, increases with CALL/CREATE).
	Depth uint64 `json:"depth"`

	// ReturnData contains the return data from the last CALL/STATICCALL/etc.
	ReturnData *string `json:"returnData"`

	// Refund is the gas refund counter value.
	Refund *uint64 `json:"refund,omitempty"`

	// Error contains any error message if the opcode failed.
	Error *string `json:"error,omitempty"`

	// Stack contains the EVM stack state (RPC mode only).
	// In embedded mode this is nil - use CallToAddress instead.
	Stack *[]string `json:"stack,omitempty"`

	// CallToAddress is the target address for CALL/STATICCALL/DELEGATECALL/CALLCODE, and the
	// created address (zero if the create failed) for CREATE/CREATE2.
	// In embedded mode: set by the tracer, from stack[len-2] for calls and from the stack top
	// once a create returns to its depth.
	// In RPC mode: nil, resolved post-hoc from Stack.
	CallToAddress *string `json:"callToAddress,omitempty"`

	// PC is the program counter. Kept for RPC backward compatibility but not
	// populated in embedded mode (always 0).
	PC uint32 `json:"pc"`

	// MemorySize is the EVM memory size in bytes at the time this opcode executes.
	// Used to compute memory expansion gas between consecutive opcodes.
	// In embedded mode: captured by tracer from scope.MemoryData().
	// In RPC mode: 0 (not available).
	MemorySize uint32 `json:"memSize,omitempty"`

	// CallTransfersValue indicates whether a CALL/CALLCODE transfers non-zero ETH value.
	// True only for CALL/CALLCODE with value > 0 on the stack.
	// Used to normalize CALL gas for cold access detection.
	CallTransfersValue bool `json:"callTransfersValue,omitempty"`

	// ExtCodeCopySize is the size parameter for EXTCODECOPY opcodes.
	// Used to compute the copy cost component for cold access detection.
	ExtCodeCopySize uint32 `json:"extCodeCopySize,omitempty"`

	// Precompile is the call this CALL-family opcode made into a precompile of the active fork.
	// In embedded mode: set by the tracer, nil for calls into anything else.
	// In RPC mode: nil.
	Precompile *PrecompileCall `json:"precompile,omitempty"`
}
