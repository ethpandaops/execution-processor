package testutil

import (
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/ethpandaops/execution-processor/pkg/ethereum/execution"
)

// Trace fixture files in testdata, recorded from real transactions.
const (
	// TraceFixtureCreate is hoodi tx 0x8c246fbf (block 3847147): a CREATE2 and a CREATE, each from a nested call.
	TraceFixtureCreate = "hoodi_create_create2_0x8c246fbf.json.gz"
	// TraceFixtureEOACall is hoodi tx 0xa133dd8c (block 3847107): a CALL that sends value to an EOA.
	TraceFixtureEOACall = "hoodi_eoa_call_0xa133dd8c.json.gz"
	// TraceFixtureRefund is mainnet tx 0x410f29dd (block 26340300): an SSTORE refund below the EIP-3529 cap.
	TraceFixtureRefund = "mainnet_refund_0x410f29dd.json.gz"
	// TraceFixtureAuthorization is mainnet tx 0x36ea3e6d (block 24200000): one EIP-7702 authorization.
	TraceFixtureAuthorization = "mainnet_authorization_0x36ea3e6d.json.gz"
	// TraceFixtureCalldataFloor is mainnet tx 0xeeec9bc1 (block 26340300): calldata sent to an account
	// without code, charged the EIP-7623 calldata floor.
	TraceFixtureCalldataFloor = "mainnet_calldata_floor_0xeeec9bc1.json.gz"
	// TraceFixtureContractCreation is mainnet tx 0xd9e4a56f (block 26340302): a contract creation transaction.
	TraceFixtureContractCreation = "mainnet_create_0xd9e4a56f.json.gz"
	// TraceFixtureAccessList is mainnet tx 0x49244f25 (block 25500000): an EIP-2930 access list, no refund.
	TraceFixtureAccessList = "mainnet_access_list_0x49244f25.json.gz"
	// TraceFixturePrecompiles is mainnet tx 0x35eaca3e (block 26501946): ten sha256, two modexp and one
	// bn256 pairing STATICCALL. Recorded from a node that runs only JS tracers, so each step's stack
	// holds only what the processors read: the top 7 entries for calls, creates, RETURN, REVERT and
	// EXTCODECOPY, the top entry elsewhere.
	TraceFixturePrecompiles = "mainnet_precompiles_0x35eaca3e.json.gz"
)

// CallTraceFrame is one frame of a callTracer result.
type CallTraceFrame struct {
	Type    string           `json:"type"`
	From    string           `json:"from"`
	To      string           `json:"to"`
	Error   string           `json:"error"`
	Input   string           `json:"input"`
	Output  string           `json:"output"`
	GasUsed string           `json:"gasUsed"`
	Calls   []CallTraceFrame `json:"calls"`
}

// FixtureTransaction is the part of an eth_getTransactionByHash result the tests read.
type FixtureTransaction struct {
	To         *string `json:"to"`
	Gas        string  `json:"gas"`
	Input      string  `json:"input"`
	AccessList []struct {
		Address     string   `json:"address"`
		StorageKeys []string `json:"storageKeys"`
	} `json:"accessList"`
	AuthorizationList []json.RawMessage `json:"authorizationList"`
}

// TraceFixture is a transaction's RPC structlog trace (stack only), its callTracer result,
// and its eth_getTransactionByHash and eth_getTransactionReceipt results.
type TraceFixture struct {
	Network          string             `json:"network"`
	BlockNumber      uint64             `json:"blockNumber"`
	TransactionHash  string             `json:"transactionHash"`
	TransactionIndex int                `json:"transactionIndex"`
	CallTrace        CallTraceFrame     `json:"callTrace"`
	Transaction      FixtureTransaction `json:"transaction"`
	Receipt          struct {
		GasUsed string `json:"gasUsed"`
	} `json:"receipt"`

	Trace struct {
		Gas         uint64                `json:"gas"`
		Failed      bool                  `json:"failed"`
		ReturnValue string                `json:"returnValue"`
		StructLogs  []execution.StructLog `json:"structLogs"`
	} `json:"trace"`
}

// LoadTraceFixture reads a fixture from this package's testdata directory.
func LoadTraceFixture(t *testing.T, name string) *TraceFixture {
	t.Helper()

	f, err := os.Open(filepath.Join(fixtureDir(), name))
	if err != nil {
		t.Fatalf("open trace fixture: %v", err)
	}
	defer f.Close()

	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("read trace fixture: %v", err)
	}
	defer zr.Close()

	var fx TraceFixture
	if err := json.NewDecoder(zr).Decode(&fx); err != nil {
		t.Fatalf("decode trace fixture: %v", err)
	}

	return &fx
}

// fixtureDir is this package's testdata directory, independent of the calling test's working directory.
func fixtureDir() string {
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		return "testdata"
	}

	return filepath.Join(filepath.Dir(self), "testdata")
}

// RPCTrace returns the trace as the RPC node returns it: stacks, no tracer-computed fields.
func (fx *TraceFixture) RPCTrace() *execution.TraceTransaction {
	trace := &execution.TraceTransaction{
		Gas:        fx.Trace.Gas,
		Failed:     fx.Trace.Failed,
		Structlogs: make([]execution.StructLog, len(fx.Trace.StructLogs)),
	}

	if rv := strings.TrimPrefix(fx.Trace.ReturnValue, "0x"); rv != "" {
		trace.ReturnValue = &rv
	}

	for i := range fx.Trace.StructLogs {
		sl := fx.Trace.StructLogs[i]

		if sl.Stack != nil {
			stack := append([]string(nil), *sl.Stack...)
			sl.Stack = &stack
		}

		trace.Structlogs[i] = sl
	}

	execution.SanitizeStructLogs(trace.Structlogs)

	return trace
}

// Tx returns the fixture's transaction. Only To, Gas, Data, AccessList and AuthorizationCount are implemented.
func (fx *TraceFixture) Tx(t *testing.T) execution.Transaction {
	t.Helper()

	tx := fixtureTx{
		gas:                hexToUint64(t, fx.Transaction.Gas),
		data:               hexToBytes(t, fx.Transaction.Input),
		authorizationCount: len(fx.Transaction.AuthorizationList),
	}

	if fx.Transaction.To != nil {
		var to execution.Address

		copy(to[:], hexToBytes(t, *fx.Transaction.To))
		tx.to = &to
	}

	for _, tuple := range fx.Transaction.AccessList {
		var entry execution.AccessTuple

		copy(entry.Address[:], hexToBytes(t, tuple.Address))

		for _, key := range tuple.StorageKeys {
			var hash execution.Hash

			copy(hash[:], hexToBytes(t, key))
			entry.StorageKeys = append(entry.StorageKeys, hash)
		}

		tx.accessList = append(tx.accessList, entry)
	}

	return tx
}

// ReceiptGasUsed returns the receipt's gasUsed: what the transaction paid, after refunds and the calldata floor.
func (fx *TraceFixture) ReceiptGasUsed(t *testing.T) uint64 {
	t.Helper()

	return hexToUint64(t, fx.Receipt.GasUsed)
}

type fixtureTx struct {
	execution.Transaction

	to                 *execution.Address
	gas                uint64
	data               []byte
	accessList         []execution.AccessTuple
	authorizationCount int
}

func (tx fixtureTx) To() *execution.Address              { return tx.to }
func (tx fixtureTx) Gas() uint64                         { return tx.gas }
func (tx fixtureTx) Data() []byte                        { return tx.data }
func (tx fixtureTx) AccessList() []execution.AccessTuple { return tx.accessList }
func (tx fixtureTx) AuthorizationCount() int             { return tx.authorizationCount }

func hexToBytes(t *testing.T, s string) []byte {
	t.Helper()

	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if err != nil {
		t.Fatalf("decode hex %q: %v", s, err)
	}

	return b
}

func hexToUint64(t *testing.T, s string) uint64 {
	t.Helper()

	v, err := strconv.ParseUint(strings.TrimPrefix(s, "0x"), 16, 64)
	if err != nil {
		t.Fatalf("decode quantity %q: %v", s, err)
	}

	return v
}

// CreatedAddresses returns the address each CREATE/CREATE2 frame deployed, in execution order, per the callTracer.
func (fx *TraceFixture) CreatedAddresses() []string {
	var out []string

	var walk func(f *CallTraceFrame)

	walk = func(f *CallTraceFrame) {
		if f.Type == "CREATE" || f.Type == "CREATE2" {
			out = append(out, strings.ToLower(f.To))
		}

		for i := range f.Calls {
			walk(&f.Calls[i])
		}
	}

	walk(&fx.CallTrace)

	return out
}

// PrecompileCalls returns the callTracer's calls into precompiles, in execution order.
func (fx *TraceFixture) PrecompileCalls() []CallTraceFrame {
	var out []CallTraceFrame

	var walk func(f *CallTraceFrame)

	walk = func(f *CallTraceFrame) {
		for i := range f.Calls {
			if isPrecompileAddress(f.Calls[i].To) {
				out = append(out, f.Calls[i])
			}

			walk(&f.Calls[i])
		}
	}

	walk(&fx.CallTrace)

	return out
}

// isPrecompileAddress reports whether addr is 0x01 to 0x11 or 0x100, the precompiles from Osaka.
func isPrecompileAddress(addr string) bool {
	v, err := strconv.ParseUint(strings.TrimPrefix(addr, "0x"), 16, 64)

	return err == nil && (v >= 0x01 && v <= 0x11 || v == 0x100)
}

// EmbeddedTrace returns the trace as erigone's StructLogTracer emits it: targets, GasUsed and
// precompile calls filled, no stacks.
func (fx *TraceFixture) EmbeddedTrace() *execution.TraceTransaction {
	trace := fx.RPCTrace()
	logs := trace.Structlogs
	precompiles := fx.PrecompileCalls()

	trace.PrecompilesTraced = true

	type pendingCreate struct {
		index int
		depth uint64
	}

	var creates []pendingCreate

	pendingGas := map[uint64]int{}

	for i := range logs {
		sl := &logs[i]

		for d := range pendingGas {
			if d > sl.Depth {
				delete(pendingGas, d)
			}
		}

		if idx, ok := pendingGas[sl.Depth]; ok {
			logs[idx].GasUsed = logs[idx].Gas - sl.Gas
		}

		for len(creates) > 0 && sl.Depth <= creates[len(creates)-1].depth {
			if top := stackWord(sl, 0); top != "" {
				addr := wordToAddress(top)
				logs[creates[len(creates)-1].index].CallToAddress = &addr
			}

			creates = creates[:len(creates)-1]
		}

		sl.GasUsed = sl.GasCost

		switch sl.Op {
		case "CALL", "CALLCODE", "DELEGATECALL", "STATICCALL":
			if target := stackWord(sl, 1); target != "" {
				addr := wordToAddress(target)
				sl.CallToAddress = &addr
			}

			if sl.Op == "CALL" || sl.Op == "CALLCODE" {
				value := strings.TrimLeft(strings.TrimPrefix(stackWord(sl, 2), "0x"), "0")
				sl.CallTransfersValue = value != ""
			}

			if sl.CallToAddress != nil && isPrecompileAddress(*sl.CallToAddress) && len(precompiles) > 0 {
				sl.Precompile = embeddedPrecompileCall(&precompiles[0])
				precompiles = precompiles[1:]
			}
		case "CREATE", "CREATE2":
			creates = append(creates, pendingCreate{index: i, depth: sl.Depth})
		}

		pendingGas[sl.Depth] = i
	}

	for i := range logs {
		logs[i].Stack = nil
	}

	return trace
}

// embeddedPrecompileCall is the precompile call the tracer records for a callTracer frame.
func embeddedPrecompileCall(f *CallTraceFrame) *execution.PrecompileCall {
	input, err := hex.DecodeString(strings.TrimPrefix(f.Input, "0x"))
	if err != nil {
		panic(err)
	}

	gasUsed, err := strconv.ParseUint(strings.TrimPrefix(f.GasUsed, "0x"), 16, 64)
	if err != nil {
		panic(err)
	}

	var to execution.Address

	addr, err := hex.DecodeString(strings.TrimPrefix(f.To, "0x"))
	if err != nil {
		panic(err)
	}

	copy(to[20-len(addr):], addr)

	return &execution.PrecompileCall{
		Success:   f.Error == "",
		GasUsed:   gasUsed,
		InputSize: uint32(len(input)), //nolint:gosec // fixture inputs are small
		Input:     execution.KeepPrecompileInput(to, input),
	}
}

// stackWord returns the stack item n positions below the top, or "" if the stack is shorter.
func stackWord(sl *execution.StructLog, n int) string {
	if sl.Stack == nil || len(*sl.Stack) <= n {
		return ""
	}

	return (*sl.Stack)[len(*sl.Stack)-1-n]
}

// wordToAddress takes the low 20 bytes of a stack word, as the tracer's uint256.Bytes20 does.
func wordToAddress(word string) string {
	h := strings.ToLower(strings.TrimPrefix(word, "0x"))
	if len(h) > 40 {
		h = h[len(h)-40:]
	}

	return "0x" + strings.Repeat("0", 40-len(h)) + h
}
