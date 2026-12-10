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

	Structlogs []StructLog
}

// modexpAddress is the modexp precompile (EIP-198).
var modexpAddress = Address{19: 0x05}

// MaxKeptPrecompileInput is the most input bytes KeepPrecompileInput keeps: 96 bytes of lengths
// and up to 1024 bytes each of base, exponent and modulus, the most modexp reads from Osaka
// (EIP-7823).
const MaxKeptPrecompileInput = 96 + 3*1024

// PrecompileCall is a CALL-family opcode's call into a precompile.
type PrecompileCall struct {
	// Success is false when the precompile failed (malformed input, out of gas) or the call
	// failed before it ran (call depth, insufficient balance). ecrecover (0x01) and P256VERIFY
	// (0x100) report an invalid signature by succeeding with empty output, so Success is not
	// whether a signature was valid.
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
// stored: the first MaxKeptPrecompileInput bytes of a modexp (0x05) call's input, non-nil even
// when the input is empty, and nil for every other precompile.
func KeepPrecompileInput(addr Address, input []byte) []byte {
	if addr != modexpAddress {
		return nil
	}

	kept := make([]byte, min(len(input), MaxKeptPrecompileInput))
	copy(kept, input)

	return kept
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
	// PC is the program counter. Kept for RPC backward compatibility but not
	// populated in embedded mode (always 0).
	PC uint32 `json:"pc"`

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
