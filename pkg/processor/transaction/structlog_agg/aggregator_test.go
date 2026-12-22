package structlog_agg

import (
	"math/big"
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/execution-processor/pkg/ethereum/execution"
)

const testAddress = "0x1234567890123456789012345678901234567890"

// getSummaryRow returns the summary row (Operation == "") for a given frame ID.
func getSummaryRow(rows []CallFrameRow, frameID uint32) *CallFrameRow {
	for i := range rows {
		if rows[i].Operation == "" && rows[i].CallFrameID == frameID {
			return &rows[i]
		}
	}

	return nil
}

// getOpcodeRow returns the per-opcode row for a given frame ID and operation.
func getOpcodeRow(rows []CallFrameRow, frameID uint32, operation string) *CallFrameRow {
	for i := range rows {
		if rows[i].Operation == operation && rows[i].CallFrameID == frameID {
			return &rows[i]
		}
	}

	return nil
}

// countSummaryRows counts the number of summary rows (Operation == "").
func countSummaryRows(rows []CallFrameRow) int {
	count := 0

	for _, row := range rows {
		if row.Operation == "" {
			count++
		}
	}

	return count
}

func TestFrameAggregator_SingleFrame(t *testing.T) {
	aggregator := NewFrameAggregator()

	// Simulate a simple transaction with only root frame
	structlogs := []struct {
		op      string
		depth   uint64
		gas     uint64
		gasUsed uint64
		refund  *uint64
		errStr  *string
	}{
		{"PUSH1", 1, 1000, 3, nil, nil},
		{"PUSH1", 1, 997, 3, nil, nil},
		{"ADD", 1, 994, 3, nil, nil},
		{"STOP", 1, 991, 0, nil, nil},
	}

	framePath := []uint32{0}

	for i, sl := range structlogs {
		execSl := &execution.StructLog{
			Op:    sl.op,
			Depth: sl.depth,
			Gas:   sl.gas,
		}

		var prevSl *execution.StructLog
		if i > 0 {
			prevSl = &execution.StructLog{
				Op:    structlogs[i-1].op,
				Depth: structlogs[i-1].depth,
			}
		}

		// For simple opcodes, gasSelf == gasUsed
		aggregator.ProcessStructlog(execSl, i, 0, framePath, sl.gasUsed, sl.gasUsed, nil, prevSl, 0, 0, 0, 0)
	}

	trace := &execution.TraceTransaction{
		Gas:    1000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 100)

	// Should have 1 summary row + 3 per-opcode rows (PUSH1, ADD, STOP)
	assert.Equal(t, 1, countSummaryRows(frames))

	// Check summary row
	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)
	assert.Equal(t, uint32(0), summaryRow.CallFrameID)
	assert.Nil(t, summaryRow.ParentCallFrameID)
	assert.Equal(t, uint32(0), summaryRow.Depth)
	assert.Equal(t, uint64(4), summaryRow.OpcodeCount)
	assert.Equal(t, uint64(0), summaryRow.ErrorCount)
	assert.Equal(t, "", summaryRow.CallType)
	assert.Equal(t, "", summaryRow.Operation)

	// Check per-opcode rows
	push1Row := getOpcodeRow(frames, 0, "PUSH1")
	require.NotNil(t, push1Row)
	assert.Equal(t, uint64(2), push1Row.OpcodeCount) // 2x PUSH1

	addRow := getOpcodeRow(frames, 0, "ADD")
	require.NotNil(t, addRow)
	assert.Equal(t, uint64(1), addRow.OpcodeCount)
}

func TestFrameAggregator_NestedCalls(t *testing.T) {
	aggregator := NewFrameAggregator()

	// Simulate transaction with nested CALL
	// Root frame (depth 1) -> CALL -> Child frame (depth 2)

	// Frame 0 (root) - depth 1
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   10000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// CALL opcode: gasUsed includes child gas, gasSelf is just the CALL overhead
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   9997,
	}, 1, 0, []uint32{0}, 5000, 100, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Frame 1 (child) - depth 2
	callAddr := testAddress

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 2,
		Gas:   5000,
	}, 2, 1, []uint32{0, 1}, 3, 3, &callAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "RETURN",
		Depth: 2,
		Gas:   4997,
	}, 3, 1, []uint32{0, 1}, 0, 0, nil, &execution.StructLog{Op: "PUSH1", Depth: 2}, 0, 0, 0, 0)

	// Back to root frame
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   4997,
	}, 4, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "RETURN", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    10000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 500)

	// Should have 2 summary rows (root + child) + per-opcode rows
	assert.Equal(t, 2, countSummaryRows(frames))

	// Get summary rows for root and child frames
	rootFrame := getSummaryRow(frames, 0)
	childFrame := getSummaryRow(frames, 1)

	require.NotNil(t, rootFrame, "root frame should exist")
	require.NotNil(t, childFrame, "child frame should exist")

	// Verify root frame
	assert.Equal(t, uint32(0), rootFrame.CallFrameID)
	assert.Nil(t, rootFrame.ParentCallFrameID)
	assert.Equal(t, uint32(0), rootFrame.Depth)
	assert.Equal(t, uint64(3), rootFrame.OpcodeCount) // PUSH1, CALL, STOP
	assert.Equal(t, "", rootFrame.CallType)

	// Verify child frame
	assert.Equal(t, uint32(1), childFrame.CallFrameID)
	require.NotNil(t, childFrame.ParentCallFrameID)
	assert.Equal(t, uint32(0), *childFrame.ParentCallFrameID)
	assert.Equal(t, uint32(1), childFrame.Depth)       // 0-based depth
	assert.Equal(t, uint64(2), childFrame.OpcodeCount) // PUSH1, RETURN
	assert.Equal(t, "CALL", childFrame.CallType)
}

func TestFrameAggregator_ErrorCounting(t *testing.T) {
	aggregator := NewFrameAggregator()

	errMsg := "execution reverted"

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   1000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "REVERT",
		Depth: 1,
		Gas:   997,
		Error: &errMsg,
	}, 1, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    1000,
		Failed: true,
	}

	frames := aggregator.Finalize(trace, 100)

	assert.Equal(t, 1, countSummaryRows(frames))

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)
	assert.Equal(t, uint64(1), summaryRow.ErrorCount)

	// Check that REVERT opcode row also has error count
	revertRow := getOpcodeRow(frames, 0, "REVERT")
	require.NotNil(t, revertRow)
	assert.Equal(t, uint64(1), revertRow.ErrorCount)
}

func TestIsParentOf(t *testing.T) {
	tests := []struct {
		name       string
		parentPath []uint32
		childPath  []uint32
		expected   bool
	}{
		{
			name:       "direct parent",
			parentPath: []uint32{0},
			childPath:  []uint32{0, 1},
			expected:   true,
		},
		{
			name:       "nested parent",
			parentPath: []uint32{0, 1},
			childPath:  []uint32{0, 1, 2},
			expected:   true,
		},
		{
			name:       "not a parent - same length",
			parentPath: []uint32{0, 1},
			childPath:  []uint32{0, 2},
			expected:   false,
		},
		{
			name:       "not a parent - grandchild",
			parentPath: []uint32{0},
			childPath:  []uint32{0, 1, 2},
			expected:   false,
		},
		{
			name:       "not a parent - different path",
			parentPath: []uint32{0, 1},
			childPath:  []uint32{0, 2, 3},
			expected:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isParentOf(tt.parentPath, tt.childPath)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestFrameAggregator_EOAFrame(t *testing.T) {
	// Test that EOA frames (synthetic rows with operation="") have opcode_count=0
	aggregator := NewFrameAggregator()

	// Root frame with CALL to EOA
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   10000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   9997,
	}, 1, 0, []uint32{0}, 100, 100, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic EOA frame (operation = "", depth = 2)
	eoaAddr := "0xEOAEOAEOAEOAEOAEOAEOAEOAEOAEOAEOAEOAEOAE"

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "", // Empty = synthetic EOA row
		Depth: 2,
		Gas:   0,
	}, 1, 1, []uint32{0, 1}, 0, 0, &eoaAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	// Back to root frame
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   9897,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    10000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 500)

	// Should have 2 summary rows (root + EOA)
	assert.Equal(t, 2, countSummaryRows(frames))

	// Get summary rows for root and EOA frames
	rootFrame := getSummaryRow(frames, 0)
	eoaFrame := getSummaryRow(frames, 1)

	require.NotNil(t, rootFrame, "root frame should exist")
	require.NotNil(t, eoaFrame, "EOA frame should exist")

	// Root frame: 3 real opcodes (PUSH1, CALL, STOP)
	assert.Equal(t, uint64(3), rootFrame.OpcodeCount)

	// EOA frame: 0 opcodes (only synthetic row with op="")
	assert.Equal(t, uint64(0), eoaFrame.OpcodeCount)
	assert.Equal(t, "CALL", eoaFrame.CallType)
	require.NotNil(t, eoaFrame.TargetAddress)
	assert.Equal(t, eoaAddr, *eoaFrame.TargetAddress)
}

func TestFrameAggregator_SetRootTargetAddress(t *testing.T) {
	aggregator := NewFrameAggregator()

	// Process a simple root frame
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   1000,
	}, 0, 0, []uint32{0}, 0, 0, nil, nil, 0, 0, 0, 0)

	// Set root target address (simulating tx.To())
	rootAddr := testAddress
	aggregator.SetRootTargetAddress(&rootAddr)

	trace := &execution.TraceTransaction{
		Gas:    1000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 100)

	assert.Equal(t, 1, countSummaryRows(frames))

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)
	require.NotNil(t, summaryRow.TargetAddress)
	assert.Equal(t, rootAddr, *summaryRow.TargetAddress)
}

func TestFrameAggregator_FailedTransaction_NoRefundButHasIntrinsic(t *testing.T) {
	// Test that failed transactions do NOT have gas_refund but DO have intrinsic_gas.
	// Intrinsic gas is ALWAYS charged (before EVM execution begins).
	// For failed transactions, refunds are accumulated during execution but NOT applied
	// to the final gas calculation.
	aggregator := NewFrameAggregator()

	errMsg := "execution reverted"
	refundValue := uint64(4800) // Refund accumulated during execution

	// Simulate a transaction that accumulates refunds but then fails
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   80000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// SSTORE that generates a refund
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:     "SSTORE",
		Depth:  1,
		Gas:    79997,
		Refund: &refundValue, // Refund accumulated
	}, 1, 0, []uint32{0}, 20000, 20000, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Transaction fails with REVERT
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:     "REVERT",
		Depth:  1,
		Gas:    59997,
		Error:  &errMsg,
		Refund: &refundValue, // Refund still present but won't be applied
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "SSTORE", Depth: 1}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    80000,
		Failed: true,
	}

	frames := aggregator.Finalize(trace, 21000)

	assert.Equal(t, 1, countSummaryRows(frames))

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)

	// Error count should be 1
	assert.Equal(t, uint64(1), summaryRow.ErrorCount)

	// GasRefund should be 0 for failed transactions
	// Even though refund was accumulated (4800), it's not applied when tx fails
	assert.Equal(t, uint64(0), summaryRow.GasRefund, "GasRefund should be 0 for failed transactions")

	// Intrinsic gas is charged before execution, so failed transactions still carry it.
	require.NotNil(t, summaryRow.IntrinsicGas, "IntrinsicGas should be set for failed transactions")
	assert.Equal(t, uint64(21000), *summaryRow.IntrinsicGas)
}

func TestFrameAggregator_SuccessfulTransaction_HasRefundAndIntrinsic(t *testing.T) {
	// Test that successful transactions DO have gas_refund and intrinsic_gas set.
	aggregator := NewFrameAggregator()

	refundValue := uint64(4800)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   80000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// SSTORE that generates a refund
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:     "SSTORE",
		Depth:  1,
		Gas:    79997,
		Refund: &refundValue,
	}, 1, 0, []uint32{0}, 20000, 20000, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Successful STOP
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:     "STOP",
		Depth:  1,
		Gas:    59997,
		Refund: &refundValue,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "SSTORE", Depth: 1}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    80000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 21000)

	assert.Equal(t, 1, countSummaryRows(frames))

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)

	// Error count should be 0
	assert.Equal(t, uint64(0), summaryRow.ErrorCount)

	// GasRefund should be set for successful transactions
	assert.Equal(t, refundValue, summaryRow.GasRefund)

	require.NotNil(t, summaryRow.IntrinsicGas)
	assert.Equal(t, uint64(21000), *summaryRow.IntrinsicGas)
}

func TestFrameAggregator_RevertWithoutOpcodeError(t *testing.T) {
	// Test that REVERT transactions are correctly detected as failed even when
	// the REVERT opcode itself has no error field set.
	//
	// REVERT is a successful opcode execution that causes transaction failure.
	// Unlike "out of gas" errors where the opcode has an error field, REVERT
	// executes successfully but reverts state changes. The failure is indicated
	// by trace.Failed = true, NOT by individual opcode errors.
	aggregator := NewFrameAggregator()

	// Simulate a transaction that reverts: PUSH1 -> REVERT
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   50000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// REVERT opcode with NO error field (realistic behavior)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "REVERT",
		Depth: 1,
		Gas:   49997,
		// Note: NO Error field set - REVERT executes successfully
	}, 1, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// trace.Failed is true because the transaction reverted
	trace := &execution.TraceTransaction{
		Gas:    50000,
		Failed: true, // This is how REVERT is indicated
	}

	frames := aggregator.Finalize(trace, 30000)

	assert.Equal(t, 1, countSummaryRows(frames))

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)

	// Error count MUST be 1 even though no opcode had an error field
	// This is the key assertion: trace.Failed should set error_count = 1
	assert.Equal(t, uint64(1), summaryRow.ErrorCount,
		"ErrorCount should be 1 for REVERT transactions even without opcode errors")

	// GasRefund should be 0 for failed transactions
	assert.Equal(t, uint64(0), summaryRow.GasRefund,
		"GasRefund should be 0 for reverted transactions")
}

func TestMapOpcodeToCallType(t *testing.T) {
	tests := []struct {
		opcode   string
		expected string
	}{
		{"CALL", "CALL"},
		{"CALLCODE", "CALLCODE"},
		{"DELEGATECALL", "DELEGATECALL"},
		{"STATICCALL", "STATICCALL"},
		{"CREATE", "CREATE"},
		{"CREATE2", "CREATE2"},
		{"PUSH1", "UNKNOWN"},
		{"STOP", "UNKNOWN"},
	}

	for _, tt := range tests {
		t.Run(tt.opcode, func(t *testing.T) {
			result := mapOpcodeToCallType(tt.opcode)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestFrameAggregator_PrecompileFrame(t *testing.T) {
	// Test that precompile calls (CALL to 0x01-0x11, 0x100) emit synthetic frames
	// with the correct gas split: parent CALL retains overhead (100), precompile
	// frame gets the remaining execution gas.
	aggregator := NewFrameAggregator()

	precompileAddr := "0x0000000000000000000000000000000000000001" // ecrecover

	// Root frame opcodes
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   10000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// CALL to precompile: gasSelf=3100 (100 overhead + 3000 precompile execution).
	// With precompile gas extraction:
	//   effectiveGasSelf = 100 (overhead only)
	//   precompileGas = 3000 (execution gas)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   9997,
	}, 1, 0, []uint32{0}, 3100, 100, &precompileAddr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic precompile frame (gas = precompileGas = 3000)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 1, 1, []uint32{0, 1}, 3000, 3000, &precompileAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	// Back to root frame
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   6897,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{
		Gas:    10000,
		Failed: false,
	}

	frames := aggregator.Finalize(trace, 5000)

	// Should have 2 summary rows: root + precompile synthetic frame
	assert.Equal(t, 2, countSummaryRows(frames))

	rootFrame := getSummaryRow(frames, 0)
	precompileFrame := getSummaryRow(frames, 1)

	require.NotNil(t, rootFrame, "root frame should exist")
	require.NotNil(t, precompileFrame, "precompile frame should exist")

	// Root frame: 3 real opcodes (PUSH1, CALL, STOP)
	assert.Equal(t, uint64(3), rootFrame.OpcodeCount)

	// Precompile frame: 0 opcodes (synthetic), gas > 0
	assert.Equal(t, uint64(0), precompileFrame.OpcodeCount)
	assert.Equal(t, "CALL", precompileFrame.CallType)
	require.NotNil(t, precompileFrame.TargetAddress)
	assert.Equal(t, precompileAddr, *precompileFrame.TargetAddress)

	// Precompile frame gas_cumulative should reflect precompile execution gas
	assert.Equal(t, uint64(3000), precompileFrame.GasCumulative)

	// Verify parent CALL opcode row has only overhead gas (100)
	callRow := getOpcodeRow(frames, 0, "CALL")
	require.NotNil(t, callRow)
	assert.Equal(t, uint64(100), callRow.Gas, "parent CALL gas should only include overhead")
}

func TestFrameAggregator_PrecompileGasSplitInvariant(t *testing.T) {
	// Verify the gas split invariant:
	// SUM(parent CALL overhead) + SUM(precompile frame gas) == SUM(original CALL gasSelf)
	aggregator := NewFrameAggregator()

	precompileAddr := "0x0000000000000000000000000000000000000002" // sha256

	originalGasSelf := uint64(5100) // 100 overhead + 5000 precompile
	overhead := uint64(100)
	precompileGas := originalGasSelf - overhead

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   20000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// CALL with effectiveGasSelf = overhead
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   19997,
	}, 1, 0, []uint32{0}, originalGasSelf, overhead, &precompileAddr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic precompile frame
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 1, 1, []uint32{0, 1}, precompileGas, precompileGas, &precompileAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   14897,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{Gas: 20000, Failed: false}
	frames := aggregator.Finalize(trace, 10000)

	// Verify invariant: CALL opcode gas + precompile frame gas == original gasSelf
	callRow := getOpcodeRow(frames, 0, "CALL")
	precompileFrame := getSummaryRow(frames, 1)

	require.NotNil(t, callRow)
	require.NotNil(t, precompileFrame)

	assert.Equal(t, originalGasSelf, callRow.Gas+precompileFrame.GasCumulative,
		"gas split invariant: CALL overhead + precompile gas == original gasSelf")
}

func TestFrameAggregator_EOAFrameUnchanged(t *testing.T) {
	// Verify that EOA calls still produce synthetic frames with gas=0
	// (unchanged behavior after precompile frame changes).
	aggregator := NewFrameAggregator()

	eoaAddr := testAddress

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   10000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// CALL to EOA: gasSelf=100, no precompile gas extraction
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   9997,
	}, 1, 0, []uint32{0}, 100, 100, &eoaAddr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic EOA frame (gas = 0)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 1, 1, []uint32{0, 1}, 0, 0, &eoaAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   9897,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{Gas: 10000, Failed: false}
	frames := aggregator.Finalize(trace, 5000)

	assert.Equal(t, 2, countSummaryRows(frames))

	eoaFrame := getSummaryRow(frames, 1)
	require.NotNil(t, eoaFrame)

	// EOA frame: gas = 0, gas_cumulative = 0
	assert.Equal(t, uint64(0), eoaFrame.Gas)
	assert.Equal(t, uint64(0), eoaFrame.GasCumulative)
	assert.Equal(t, uint64(0), eoaFrame.OpcodeCount)
	require.NotNil(t, eoaFrame.TargetAddress)
	assert.Equal(t, eoaAddr, *eoaFrame.TargetAddress)
}

func TestFrameAggregator_MultiplePrecompileCalls(t *testing.T) {
	// Test transaction with multiple precompile calls producing correct
	// number of synthetic frames, each with correct gas.
	aggregator := NewFrameAggregator()

	ecrecoverAddr := "0x0000000000000000000000000000000000000001"
	sha256Addr := "0x0000000000000000000000000000000000000002"

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   50000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// First precompile call: ecrecover (gas = 3100 = 100 + 3000)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   49997,
	}, 1, 0, []uint32{0}, 3100, 100, &ecrecoverAddr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic frame for ecrecover
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 1, 1, []uint32{0, 1}, 3000, 3000, &ecrecoverAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	// Some opcodes between the two precompile calls
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   46897,
	}, 2, 0, []uint32{0}, 3, 3, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	// Second precompile call: sha256 (gas = 1100 = 100 + 1000)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STATICCALL",
		Depth: 1,
		Gas:   46894,
	}, 3, 0, []uint32{0}, 1100, 100, &sha256Addr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic frame for sha256
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 3, 2, []uint32{0, 2}, 1000, 1000, &sha256Addr, &execution.StructLog{Op: "STATICCALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   45794,
	}, 4, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{Gas: 50000, Failed: false}
	frames := aggregator.Finalize(trace, 30000)

	// Should have 3 summary rows: root + ecrecover + sha256
	assert.Equal(t, 3, countSummaryRows(frames))

	ecrecoverFrame := getSummaryRow(frames, 1)
	sha256Frame := getSummaryRow(frames, 2)

	require.NotNil(t, ecrecoverFrame)
	require.NotNil(t, sha256Frame)

	assert.Equal(t, uint64(3000), ecrecoverFrame.GasCumulative)
	require.NotNil(t, ecrecoverFrame.TargetAddress)
	assert.Equal(t, ecrecoverAddr, *ecrecoverFrame.TargetAddress)

	assert.Equal(t, uint64(1000), sha256Frame.GasCumulative)
	require.NotNil(t, sha256Frame.TargetAddress)
	assert.Equal(t, sha256Addr, *sha256Frame.TargetAddress)
}

func TestFrameAggregator_ResourceGasAccumulation(t *testing.T) {
	// Verify that the 5 resource gas fields accumulate correctly in per-opcode
	// rows and that summary rows SUM across all per-opcode rows.
	aggregator := NewFrameAggregator()

	// Three opcodes with varying memory words and cold access counts.
	// Op 0: MSTORE, wb=0, wa=1, cold=0
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "MSTORE", Depth: 1, Gas: 10000,
	}, 0, 0, []uint32{0}, 6, 6, nil, nil, 0, 1, 0, 0)

	// Op 1: SLOAD, wb=1, wa=3, cold=1
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "SLOAD", Depth: 1, Gas: 9994, GasCost: 2100,
	}, 1, 0, []uint32{0}, 2100, 2100, nil, &execution.StructLog{Op: "MSTORE", Depth: 1}, 1, 3, 0, 1)

	// Op 2: SLOAD, wb=3, wa=5, cold=0
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "SLOAD", Depth: 1, Gas: 7894, GasCost: 100,
	}, 2, 0, []uint32{0}, 100, 100, nil, &execution.StructLog{Op: "SLOAD", Depth: 1}, 3, 5, 0, 0)

	// Op 3: STOP, wb=5, wa=5, cold=0
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "STOP", Depth: 1, Gas: 7794,
	}, 3, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "SLOAD", Depth: 1}, 5, 5, 0, 0)

	trace := &execution.TraceTransaction{Gas: 10000, Failed: false}
	frames := aggregator.Finalize(trace, 5000)

	// --- Per-opcode row: MSTORE ---
	mstoreRow := getOpcodeRow(frames, 0, "MSTORE")
	require.NotNil(t, mstoreRow)
	assert.Equal(t, uint64(0), mstoreRow.MemWordsSumBefore)   // SUM(wb) = 0
	assert.Equal(t, uint64(1), mstoreRow.MemWordsSumAfter)    // SUM(wa) = 1
	assert.Equal(t, uint64(0), mstoreRow.MemWordsSqSumBefore) // SUM(wb²) = 0
	assert.Equal(t, uint64(1), mstoreRow.MemWordsSqSumAfter)  // SUM(wa²) = 1
	assert.Equal(t, uint64(0), mstoreRow.ColdAccessCount)

	// --- Per-opcode row: SLOAD (2 invocations) ---
	sloadRow := getOpcodeRow(frames, 0, "SLOAD")
	require.NotNil(t, sloadRow)
	assert.Equal(t, uint64(2), sloadRow.OpcodeCount)
	assert.Equal(t, uint64(1+3), sloadRow.MemWordsSumBefore)       // SUM(wb) = 1+3
	assert.Equal(t, uint64(3+5), sloadRow.MemWordsSumAfter)        // SUM(wa) = 3+5
	assert.Equal(t, uint64(1*1+3*3), sloadRow.MemWordsSqSumBefore) // SUM(wb²) = 1+9
	assert.Equal(t, uint64(3*3+5*5), sloadRow.MemWordsSqSumAfter)  // SUM(wa²) = 9+25
	assert.Equal(t, uint64(1), sloadRow.ColdAccessCount)           // 1 cold + 0 cold

	// --- Summary row: SUM of all per-opcode rows ---
	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)

	// Sum across MSTORE + SLOAD + STOP
	// STOP: wb=5, wa=5, cold=0
	stopRow := getOpcodeRow(frames, 0, "STOP")
	require.NotNil(t, stopRow)

	expectedSumBefore := mstoreRow.MemWordsSumBefore + sloadRow.MemWordsSumBefore + stopRow.MemWordsSumBefore
	expectedSumAfter := mstoreRow.MemWordsSumAfter + sloadRow.MemWordsSumAfter + stopRow.MemWordsSumAfter
	expectedSqSumBefore := mstoreRow.MemWordsSqSumBefore + sloadRow.MemWordsSqSumBefore + stopRow.MemWordsSqSumBefore
	expectedSqSumAfter := mstoreRow.MemWordsSqSumAfter + sloadRow.MemWordsSqSumAfter + stopRow.MemWordsSqSumAfter
	expectedCold := mstoreRow.ColdAccessCount + sloadRow.ColdAccessCount + stopRow.ColdAccessCount
	expectedMemExp := mstoreRow.MemExpansionGas + sloadRow.MemExpansionGas + stopRow.MemExpansionGas

	assert.Equal(t, expectedSumBefore, summaryRow.MemWordsSumBefore)
	assert.Equal(t, expectedSumAfter, summaryRow.MemWordsSumAfter)
	assert.Equal(t, expectedSqSumBefore, summaryRow.MemWordsSqSumBefore)
	assert.Equal(t, expectedSqSumAfter, summaryRow.MemWordsSqSumAfter)
	assert.Equal(t, expectedCold, summaryRow.ColdAccessCount)
	assert.Equal(t, expectedMemExp, summaryRow.MemExpansionGas)
}

func TestFrameAggregator_ResourceGasNestedFrames(t *testing.T) {
	// Verify resource gas fields accumulate independently per frame.
	aggregator := NewFrameAggregator()

	// Root frame: CALL
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "CALL", Depth: 1, Gas: 10000,
	}, 0, 0, []uint32{0}, 5000, 100, nil, nil, 2, 4, 0, 1)

	// Child frame: SLOAD (cold)
	callAddr := testAddress
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "SLOAD", Depth: 2, Gas: 5000, GasCost: 2100,
	}, 1, 1, []uint32{0, 1}, 2100, 2100, &callAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 1, 0, 1)

	// Child frame: RETURN
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "RETURN", Depth: 2, Gas: 2900,
	}, 2, 1, []uint32{0, 1}, 0, 0, nil, &execution.StructLog{Op: "SLOAD", Depth: 2}, 1, 1, 0, 0)

	// Root frame: STOP
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "STOP", Depth: 1, Gas: 5000,
	}, 3, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "RETURN", Depth: 2}, 4, 4, 0, 0)

	trace := &execution.TraceTransaction{Gas: 10000, Failed: false}
	frames := aggregator.Finalize(trace, 5000)

	// Root summary: CALL(wb=2,wa=4,cold=1) + STOP(wb=4,wa=4,cold=0)
	rootSummary := getSummaryRow(frames, 0)
	require.NotNil(t, rootSummary)
	assert.Equal(t, uint64(2+4), rootSummary.MemWordsSumBefore)
	assert.Equal(t, uint64(4+4), rootSummary.MemWordsSumAfter)
	assert.Equal(t, uint64(1), rootSummary.ColdAccessCount)

	// Child summary: SLOAD(wb=0,wa=1,cold=1) + RETURN(wb=1,wa=1,cold=0)
	childSummary := getSummaryRow(frames, 1)
	require.NotNil(t, childSummary)
	assert.Equal(t, uint64(0+1), childSummary.MemWordsSumBefore)
	assert.Equal(t, uint64(1+1), childSummary.MemWordsSumAfter)
	assert.Equal(t, uint64(1), childSummary.ColdAccessCount)
}

func TestFrameAggregator_ResourceGasZeroValues(t *testing.T) {
	// When all resource gas values are 0, fields should remain 0.
	aggregator := NewFrameAggregator()

	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "PUSH1", Depth: 1, Gas: 1000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "STOP", Depth: 1, Gas: 997,
	}, 1, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{Gas: 1000, Failed: false}
	frames := aggregator.Finalize(trace, 100)

	summaryRow := getSummaryRow(frames, 0)
	require.NotNil(t, summaryRow)
	assert.Equal(t, uint64(0), summaryRow.MemWordsSumBefore)
	assert.Equal(t, uint64(0), summaryRow.MemWordsSumAfter)
	assert.Equal(t, uint64(0), summaryRow.MemWordsSqSumBefore)
	assert.Equal(t, uint64(0), summaryRow.MemWordsSqSumAfter)
	assert.Equal(t, uint64(0), summaryRow.MemExpansionGas)
	assert.Equal(t, uint64(0), summaryRow.ColdAccessCount)
}

func TestFrameAggregator_ResourceGasSyntheticFrameIgnored(t *testing.T) {
	// Synthetic frames (op="") should NOT accumulate resource gas into per-opcode stats.
	aggregator := NewFrameAggregator()

	eoaAddr := testAddress

	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "CALL", Depth: 1, Gas: 10000,
	}, 0, 0, []uint32{0}, 100, 100, nil, nil, 2, 3, 0, 1)

	// Synthetic EOA frame with non-zero resource gas values (passed as 0 in practice,
	// but verify the contract: op="" means don't accumulate).
	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "", Depth: 2,
	}, 0, 1, []uint32{0, 1}, 0, 0, &eoaAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op: "STOP", Depth: 1, Gas: 9900,
	}, 1, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 3, 3, 0, 0)

	trace := &execution.TraceTransaction{Gas: 10000, Failed: false}
	frames := aggregator.Finalize(trace, 5000)

	// EOA frame should have zero resource gas (no real opcodes).
	eoaFrame := getSummaryRow(frames, 1)
	require.NotNil(t, eoaFrame)
	assert.Equal(t, uint64(0), eoaFrame.MemWordsSumBefore)
	assert.Equal(t, uint64(0), eoaFrame.ColdAccessCount)
}

func TestFrameAggregator_PrecompileGasSelfLessThanOverhead(t *testing.T) {
	// Edge case: gasSelf <= overhead (100). No gas split occurs —
	// precompileGas stays 0, effectiveGasSelf stays at gasSelf.
	aggregator := NewFrameAggregator()

	precompileAddr := "0x0000000000000000000000000000000000000004" // identity

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "PUSH1",
		Depth: 1,
		Gas:   10000,
	}, 0, 0, []uint32{0}, 3, 3, nil, nil, 0, 0, 0, 0)

	// CALL to precompile with gasSelf=50 (less than overhead=100)
	// This shouldn't split — effectiveGasSelf stays 50
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "CALL",
		Depth: 1,
		Gas:   9997,
	}, 1, 0, []uint32{0}, 50, 50, &precompileAddr, &execution.StructLog{Op: "PUSH1", Depth: 1}, 0, 0, 0, 0)

	// Synthetic frame with gas=0 (no precompile gas extracted)
	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "",
		Depth: 2,
	}, 1, 1, []uint32{0, 1}, 0, 0, &precompileAddr, &execution.StructLog{Op: "CALL", Depth: 1}, 0, 0, 0, 0)

	aggregator.ProcessStructlog(&execution.StructLog{
		Op:    "STOP",
		Depth: 1,
		Gas:   9947,
	}, 2, 0, []uint32{0}, 0, 0, nil, &execution.StructLog{Op: "", Depth: 2}, 0, 0, 0, 0)

	trace := &execution.TraceTransaction{Gas: 10000, Failed: false}
	frames := aggregator.Finalize(trace, 5000)

	callRow := getOpcodeRow(frames, 0, "CALL")
	require.NotNil(t, callRow)
	assert.Equal(t, uint64(50), callRow.Gas, "CALL gas should remain 50 when gasSelf <= overhead")

	precompileFrame := getSummaryRow(frames, 1)
	require.NotNil(t, precompileFrame)
	assert.Equal(t, uint64(0), precompileFrame.GasCumulative, "precompile frame gas should be 0")
}

func TestColumns_ResourceGasFields(t *testing.T) {
	// Verify that Append stores the 5 resource gas fields and Reset clears them.
	cols := NewColumns()

	now := time.Now()
	cols.Append(
		now, 100, "0xabc", 0,
		0, nil, []uint32{0}, 0, nil, "", "SLOAD",
		1, 0, 2100, 2100, 0, 0, 0, nil, nil,
		10, 20, 100, 400, 0, 3, // resource gas fields
		nil,
		"mainnet",
	)

	assert.Equal(t, 1, cols.Rows())
	assert.Equal(t, uint64(10), cols.MemWordsSumBefore.Row(0))
	assert.Equal(t, uint64(20), cols.MemWordsSumAfter.Row(0))
	assert.Equal(t, uint64(100), cols.MemWordsSqSumBefore.Row(0))
	assert.Equal(t, uint64(400), cols.MemWordsSqSumAfter.Row(0))
	assert.Equal(t, uint64(3), cols.ColdAccessCount.Row(0))

	// Add a second row and verify independence.
	cols.Append(
		now, 101, "0xdef", 1,
		1, nil, []uint32{0, 1}, 1, nil, "CALL", "MSTORE",
		2, 0, 6, 6, 1, 1, 0, nil, nil,
		5, 8, 25, 64, 0, 0,
		nil,
		"mainnet",
	)

	assert.Equal(t, 2, cols.Rows())
	assert.Equal(t, uint64(5), cols.MemWordsSumBefore.Row(1))
	assert.Equal(t, uint64(8), cols.MemWordsSumAfter.Row(1))
	assert.Equal(t, uint64(25), cols.MemWordsSqSumBefore.Row(1))
	assert.Equal(t, uint64(64), cols.MemWordsSqSumAfter.Row(1))
	assert.Equal(t, uint64(0), cols.ColdAccessCount.Row(1))

	// Reset and verify empty.
	cols.Reset()
	assert.Equal(t, 0, cols.Rows())
}

func TestColumns_InputContainsResourceGasFields(t *testing.T) {
	// Verify that Input() includes the 5 resource gas column names.
	cols := NewColumns()
	input := cols.Input()

	expectedNames := []string{
		"memory_words_sum_before",
		"memory_words_sum_after",
		"memory_words_sq_sum_before",
		"memory_words_sq_sum_after",
		"memory_expansion_gas",
		"cold_access_count",
	}

	inputNames := make(map[string]bool, len(input))
	for _, col := range input {
		inputNames[col.Name] = true
	}

	for _, name := range expectedNames {
		assert.True(t, inputNames[name], "Input() should contain column %q", name)
	}
}

type precompileTestTx struct {
	execution.Transaction
}

func (precompileTestTx) To() *execution.Address              { return &execution.Address{19: 0x01} }
func (precompileTestTx) Data() []byte                        { return nil }
func (precompileTestTx) AccessList() []execution.AccessTuple { return nil }
func (precompileTestTx) AuthorizationCount() int             { return 0 }

func addrPtr(s string) *string { return &s }

func TestBuildCallFrames_TracedPrecompileCalls(t *testing.T) {
	// A tracer that traces precompiles decides which calls reached one and how much gas each
	// used. 0x100 before Osaka is a cold empty account, so its call keeps all 2,600 gas and is a
	// cold access. A failed precompile consumes the gas it was given and its frame records the
	// failure. A CALL with value to identity keeps the 9,000 value cost (less the 2,300 stipend
	// it forwards) on the CALL row, where inferring the gas would hand it to the precompile.
	failed := &execution.PrecompileCall{Success: false, GasUsed: 3200, InputSize: 7}
	identity := &execution.PrecompileCall{Success: true, GasUsed: 18, InputSize: 4}
	trace := &execution.TraceTransaction{
		PrecompilesTraced: true,
		Structlogs: []execution.StructLog{
			{Op: "PUSH1", Depth: 1, Gas: 30000, GasCost: 3, GasUsed: 3},
			{Op: "STATICCALL", Depth: 1, Gas: 29997, GasCost: 100, GasUsed: 3300, CallToAddress: addrPtr("0x0000000000000000000000000000000000000008"), Precompile: failed},
			{Op: "STATICCALL", Depth: 1, Gas: 26697, GasCost: 2600, GasUsed: 2600, CallToAddress: addrPtr("0x0000000000000000000000000000000000000100")},
			{Op: "CALL", Depth: 1, Gas: 24097, GasCost: 9100, GasUsed: 6818, CallToAddress: addrPtr("0x0000000000000000000000000000000000000004"), CallTransfersValue: true, Precompile: identity},
			{Op: "STOP", Depth: 1, Gas: 17279},
		},
	}

	frames := (&Processor{}).buildCallFrames(trace, precompileTestTx{})

	pairing := getSummaryRow(frames, 1)
	require.NotNil(t, pairing)
	assert.Same(t, failed, pairing.Precompile)
	assert.Equal(t, uint64(3200), pairing.Gas)

	empty := getSummaryRow(frames, 2)
	require.NotNil(t, empty)
	assert.Nil(t, empty.Precompile)
	assert.Equal(t, uint64(0), empty.Gas)

	identityFrame := getSummaryRow(frames, 3)
	require.NotNil(t, identityFrame)
	assert.Same(t, identity, identityFrame.Precompile)
	assert.Equal(t, uint64(18), identityFrame.Gas)

	staticCalls := getOpcodeRow(frames, 0, "STATICCALL")
	require.NotNil(t, staticCalls)
	assert.Equal(t, uint64(100+2600), staticCalls.Gas, "100 of overhead for the pairing, all of the empty account's gas")
	assert.Equal(t, uint64(1), staticCalls.ColdAccessCount, "the empty account at 0x100 was cold")

	call := getOpcodeRow(frames, 0, "CALL")
	require.NotNil(t, call)
	assert.Equal(t, uint64(6800), call.Gas)
	assert.Equal(t, uint64(0), call.ColdAccessCount)

	for _, row := range frames {
		if row.CallFrameID != 1 && row.CallFrameID != 3 {
			assert.Nil(t, row.Precompile, "frame %d %s", row.CallFrameID, row.Operation)
		}
	}
}

// TestBuildCallFrames_StateGasReturnedByCall checks frame gas on Amsterdam rules, where the gas left does not
// add up to the gas used. The second call spends state gas (EIP-8037) that the first one's slot gave back, so
// neither its gas nor its caller's falls by the 97,920 state gas its SSTORE is charged.
func TestBuildCallFrames_StateGasReturnedByCall(t *testing.T) {
	trace := &execution.TraceTransaction{
		PrecompilesTraced: true,
		Structlogs: []execution.StructLog{
			{Op: "SSTORE", Depth: 1, Gas: 500000, GasCost: 12100, GasUsed: 12100},
			{Op: "DELEGATECALL", Depth: 1, Gas: 389980, GasCost: 386000, GasUsed: 113120, CallToAddress: addrPtr("0x00000000000000000000000000000000c0ffee01")},
			{Op: "SSTORE", Depth: 2, Gas: 383000, GasCost: 100, GasUsed: 100},
			{Op: "SSTORE", Depth: 2, Gas: 382900, GasCost: 12100, GasUsed: 110020},
			{Op: "STOP", Depth: 2, Gas: 370800},
			{Op: "STOP", Depth: 1, Gas: 374780},
		},
	}

	gas := make(map[uint32][2]uint64)

	for _, row := range (&Processor{}).buildCallFrames(trace, precompileTestTx{}) {
		if row.Operation == "" {
			gas[row.CallFrameID] = [2]uint64{row.Gas, row.GasCumulative}
		}
	}

	assert.Equal(t, map[uint32][2]uint64{
		0: {12100 + 3000, 12100 + 113120},
		1: {110120, 110120},
	}, gas)
}

func TestBuildCallFrames_RPCPrecompileCalls(t *testing.T) {
	// RPC traces carry stacks: the input size is the CALL's argsLength, which sits one slot deeper
	// for CALL than for STATICCALL, and the outcome is the value the call pushed.
	stack := func(items ...string) *[]string { return &items }
	trace := &execution.TraceTransaction{
		Structlogs: []execution.StructLog{
			{Op: "PUSH1", Depth: 1, Gas: 20000, GasCost: 3, Stack: stack()},
			// retLength, retOffset, argsLength, argsOffset, addr, gas
			{Op: "STATICCALL", Depth: 1, Gas: 19997, GasCost: 100, Stack: stack("0x20", "0x0", "0x7", "0x80", "0x8", "0xffff")},
			{Op: "POP", Depth: 1, Gas: 16797, GasCost: 2, Stack: stack("0x0")},
			// retLength, retOffset, argsLength, argsOffset, value, addr, gas
			{Op: "CALL", Depth: 1, Gas: 16795, GasCost: 100, Stack: stack("0x0", "0x20", "0x0", "0xc0", "0x44", "0x0", "0x5", "0xffff")},
			{Op: "STOP", Depth: 1, Gas: 16395, GasCost: 0, Stack: stack("0x0", "0x1")},
		},
	}

	frames := (&Processor{}).buildCallFrames(trace, precompileTestTx{})

	pairing := getSummaryRow(frames, 1)
	require.NotNil(t, pairing)
	require.NotNil(t, pairing.Precompile)
	assert.Equal(t, execution.PrecompileCall{Success: false, GasUsed: 3100, InputSize: 7}, *pairing.Precompile)

	modexp := getSummaryRow(frames, 2)
	require.NotNil(t, modexp)
	require.NotNil(t, modexp.Precompile)
	assert.Equal(t, execution.PrecompileCall{Success: true, GasUsed: 300, InputSize: 0xc0}, *modexp.Precompile)
}

type directPrecompileTx struct {
	precompileTestTx

	to   execution.Address
	data []byte
}

func (tx directPrecompileTx) To() *execution.Address { return &tx.to }
func (tx directPrecompileTx) Data() []byte           { return tx.data }

func TestBuildCallFrames_TransactionToPrecompile(t *testing.T) {
	// A transaction sent straight to a precompile runs no opcodes, so only its root row can
	// carry the call.
	modexp := directPrecompileTx{to: execution.Address{19: 0x05}, data: make([]byte, 99)}
	p256 := directPrecompileTx{to: execution.Address{18: 0x01}, data: make([]byte, 160)}
	contract := directPrecompileTx{to: execution.Address{19: 0x42}, data: make([]byte, 4)}
	traced := &execution.PrecompileCall{Success: true, GasUsed: 500, InputSize: 99, Input: make([]byte, 99)}

	tests := []struct {
		name  string
		trace *execution.TraceTransaction
		tx    execution.Transaction
		want  *execution.PrecompileCall
	}{
		{"traced", &execution.TraceTransaction{PrecompilesTraced: true, RootPrecompile: traced}, modexp, traced},
		{"traced empty account at 0x100 before Osaka", &execution.TraceTransaction{PrecompilesTraced: true}, p256, nil},
		{"rpc decides by address", &execution.TraceTransaction{}, modexp, &execution.PrecompileCall{Success: true, InputSize: 99}},
		{"rpc failed", &execution.TraceTransaction{Failed: true}, p256, &execution.PrecompileCall{Success: false, InputSize: 160}},
		{"rpc not a precompile", &execution.TraceTransaction{}, contract, nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rows := (&Processor{}).buildCallFrames(tt.trace, tt.tx)

			require.Len(t, rows, 1)
			assert.Equal(t, tt.want, rows[0].Precompile)
		})
	}
}

func TestColumns_PrecompileFields(t *testing.T) {
	cols := NewColumns()
	now := time.Now()

	for _, call := range []*execution.PrecompileCall{
		nil,
		{Success: false, GasUsed: 10, InputSize: 128},
		{Success: true, GasUsed: 200, InputSize: 0, Input: []byte{}},
		{Success: true, GasUsed: 200, InputSize: 3, Input: []byte{0x00, 0xab, 0x10}},
	} {
		cols.Append(now, 1, "0xabc", 0, 1, nil, []uint32{0, 1}, 1, nil, "STATICCALL", "", 0, 0, 0, 0, 1, 1, 0, nil, nil, 0, 0, 0, 0, 0, 0, call, "mainnet")
	}

	assert.Equal(t, []proto.Nullable[bool]{proto.Null[bool](), proto.NewNullable(false), proto.NewNullable(true), proto.NewNullable(true)}, columnRows(cols.PrecompileSuccess))
	assert.Equal(t, []proto.Nullable[uint32]{proto.Null[uint32](), proto.NewNullable[uint32](128), proto.NewNullable[uint32](0), proto.NewNullable[uint32](3)}, columnRows(cols.PrecompileInputSize))
	assert.Equal(t, []proto.Nullable[string]{proto.Null[string](), proto.Null[string](), proto.NewNullable("0x"), proto.NewNullable("0x00ab10")}, columnRows(cols.PrecompileInput))

	names := make([]string, 0, len(cols.Input()))
	for _, col := range cols.Input() {
		names = append(names, col.Name)
	}

	assert.Subset(t, names, []string{"precompile_success", "precompile_input_size", "precompile_input"})
}

func columnRows[T any](col *proto.ColNullable[T]) []proto.Nullable[T] {
	rows := make([]proto.Nullable[T], col.Rows())
	for i := range rows {
		rows[i] = col.Row(i)
	}

	return rows
}

// forkTx is a transaction as its intrinsic gas sees it.
type forkTx struct {
	execution.Transaction

	to             *execution.Address
	value          int64
	data           []byte
	accessList     []execution.AccessTuple
	authorizations int
}

var forkTxSender = execution.Address{0: 0xaa}

func (tx forkTx) From() execution.Address             { return forkTxSender }
func (tx forkTx) To() *execution.Address              { return tx.to }
func (tx forkTx) Value() *big.Int                     { return big.NewInt(tx.value) }
func (tx forkTx) Data() []byte                        { return tx.data }
func (tx forkTx) AccessList() []execution.AccessTuple { return tx.accessList }
func (tx forkTx) AuthorizationCount() int             { return tx.authorizations }

func TestBuildCallFrames_IntrinsicGasFollowsTheFork(t *testing.T) {
	// The Amsterdam values are what hoodi charged transactions of these shapes from block 4219717,
	// less the authorization's ACCOUNT_WRITE (9000), which is not intrinsic.
	other := &execution.Address{0: 0xbb}
	accessList := func(entries, keys int) []execution.AccessTuple {
		list := make([]execution.AccessTuple, entries)
		list[0].StorageKeys = make([]execution.Hash, keys)

		return list
	}

	tests := []struct {
		name          string
		tx            forkTx
		before, after uint64
	}{
		{"to itself (0x6f97b07e)", forkTx{to: &forkTxSender}, 21000, 12000},
		{"value to itself (0xfb2b3d08)", forkTx{to: &forkTxSender, value: 1}, 21000, 12000},
		{"call without value", forkTx{to: other}, 21000, 15000},
		{"value transfer (0xea2e457d)", forkTx{to: other, value: 1}, 21000, 21000},
		{"calldata", forkTx{to: other, data: []byte{0, 1, 2}}, 21036, 15036},
		{"creation of 33 bytes with value", forkTx{value: 1, data: make([]byte, 33)}, 53136, 24136},
		{"access list (0x66522567)", forkTx{to: other, accessList: accessList(1, 1)}, 25300, 23228},
		{"access list (0xf0738be8)", forkTx{to: other, accessList: accessList(1, 5)}, 32900, 39420},
		{"authorization (0xe6c8d337)", forkTx{to: &forkTxSender, authorizations: 1}, 46000, 19816},
		{"authorization and access list (0x6936f5bd)", forkTx{to: other, accessList: accessList(2, 2), authorizations: 1}, 54600, 39272},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, logs := range [][]execution.StructLog{nil, {{Op: "STOP", Depth: 1}}} {
				before := getSummaryRow((&Processor{}).buildCallFrames(&execution.TraceTransaction{Structlogs: logs}, tt.tx), 0)
				require.Equal(t, tt.before, *before.IntrinsicGas)

				after := getSummaryRow((&Processor{}).buildCallFrames(&execution.TraceTransaction{Amsterdam: true, Structlogs: logs}, tt.tx), 0)
				require.Equal(t, tt.after, *after.IntrinsicGas)
			}
		})
	}
}

func TestBuildCallFrames_AmsterdamStateGas(t *testing.T) {
	// A nested call creates a slot (97,920 state gas), and the transaction pays 9,000 execution and
	// 35,190 state gas for an authorization before its first opcode.
	addr := "0x00000000000000000000000000000000000000cc"
	trace := &execution.TraceTransaction{
		Amsterdam:         true,
		PrecompilesTraced: true,
		TopLevelGas:       44190,
		TopLevelStateGas:  35190,
		Structlogs: []execution.StructLog{
			{Op: "PUSH1", Depth: 1, Gas: 200000, GasCost: 3, GasUsed: 3},
			{Op: "CALL", Depth: 1, Gas: 199997, GasCost: 3000, GasUsed: 3000 + 110020, CallToAddress: &addr},
			{Op: "SSTORE", Depth: 2, Gas: 190000, GasCost: 12100, GasUsed: 110020, StateGas: 97920},
			{Op: "STOP", Depth: 1, Gas: 86977},
		},
	}

	rows := (&Processor{}).buildCallFrames(trace, forkTx{to: &forkTxSender, authorizations: 1})

	root := getSummaryRow(rows, 0)
	require.Equal(t, uint64(3+3000+44190), root.Gas)
	require.Equal(t, uint64(3+3000+110020+44190), root.GasCumulative)
	require.Equal(t, uint64(35190), *root.StateGas)

	child := getSummaryRow(rows, 1)
	require.Equal(t, uint64(110020), child.Gas)
	require.Equal(t, uint64(97920), *child.StateGas)

	sstore := getOpcodeRow(rows, 1, "SSTORE")
	require.Equal(t, uint64(97920), *sstore.StateGas)
	require.Equal(t, uint64(1), sstore.ColdAccessCount)

	call := getOpcodeRow(rows, 0, "CALL")
	require.Equal(t, uint64(3000), call.Gas)
	require.Equal(t, uint64(0), *call.StateGas)
	require.Equal(t, uint64(1), call.ColdAccessCount)

	// A transfer that creates its recipient runs no opcodes and still pays for the account.
	transfer := (&Processor{}).buildCallFrames(&execution.TraceTransaction{
		Amsterdam: true, TopLevelGas: 183600, TopLevelStateGas: 183600,
	}, forkTx{to: &execution.Address{0: 0xbb}, value: 1})
	require.Len(t, transfer, 1)
	require.Equal(t, uint64(183600), transfer[0].Gas)
	require.Equal(t, uint64(183600), transfer[0].GasCumulative)
	require.Equal(t, uint64(183600), *transfer[0].StateGas)

	// Before Amsterdam there is no state gas to report, which is not the same as none used.
	trace.Amsterdam = false
	for _, row := range (&Processor{}).buildCallFrames(trace, forkTx{to: &forkTxSender}) {
		require.Nil(t, row.StateGas)
	}
}
