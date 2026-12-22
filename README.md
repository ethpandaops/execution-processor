# Execution Processor

A distributed system for processing Ethereum execution layer data with support for transaction structlogs, leader election, and horizontal scaling.

## Features

- **Transaction Structlog Processing**: Extract and store detailed execution traces for every transaction
- **Structlog Aggregation**: Aggregate per-opcode gas data into call frame rows with resource gas decomposition
- **Distributed Processing**: Redis-backed task queues with priority-based processing
- **Leader Election**: Built-in leader election for coordinated block processing
- **Dual Processing Modes**: Forwards (real-time) and backwards (backfill) processing
- **State Management**: Track processing progress with ClickHouse storage
- **Resource Management**: Memory-optimized chunked processing with leak prevention
- **Queue Prioritization**: Separate queues for forwards/backwards processing

## Quick Start

1. **Prerequisites**
   - Go 1.21+
   - ClickHouse database
   - Redis server
   - Ethereum execution node (e.g., Geth, Nethermind)

2. **Configuration**
   ```bash
   cp example_config.yaml config.yaml
   # Edit config.yaml with your database and node URLs
   ```

3. **Run**
   ```bash
   go build -o execution-processor
   ./execution-processor --config config.yaml
   ```

## Configuration

### Core Components

- **Ethereum Nodes**: Configure execution node endpoints
- **Redis**: Task queue and leader election coordination
- **State Manager**: Track processing progress in ClickHouse
- **Processors**: Configure structlog extraction settings

### Environment Variables

Config values can come from environment variables, so credentials don't have to be written into the file. Placeholders in YAML values are replaced after the file is parsed:

| Placeholder | Result |
| --- | --- |
| `${VAR}` | The value of `VAR`. Loading fails, naming the variable, if `VAR` is unset or empty. |
| `${VAR:-default}` | The value of `VAR`, or `default` if `VAR` is unset or empty. |

A value is used exactly as set in the environment, including tabs, newlines, quotes and `#`, and cannot change the structure of the config. Only the braced form is replaced: `$VAR`, `$$`, an unclosed `${` and any other `$` stay as written, and mapping keys and comments are never changed. An unquoted placeholder takes the type of its value, so `port: ${PORT}` works for numeric fields, except that a value resolving to null (`null`, `~`, an empty default) stays a string; a quoted placeholder is always a string. Inside flow collections (`{...}`, `[...]`) quote placeholders, since `{` and `}` are YAML syntax there.

```yaml
redis:
  address: "redis://:${REDIS_PASSWORD}@localhost:6379"
ethereum:
  execution:
    - name: "execution-1"
      nodeAddress: "${EXECUTION_NODE_ADDRESS:-http://localhost:8545}"
```

### Processing Modes

- **Forwards**: Process new blocks as they arrive (priority 10)
- **Backwards**: Backfill historical blocks (priority 5)

### Queue Architecture

```
┌─────────────────────────────────────────┐
│  Priority Queue System                  │
├─────────────────────────────────────────┤
│  1. Forwards Processing    (Priority 10)│
│  2. Backwards Processing   (Priority 5) │
└─────────────────────────────────────────┘
```

Priorities are weights, not a strict order: when workers are busy, each processor's queue keeps a share of them, so a long `structlog_agg` backlog cannot hold back `transaction_simple` tasks. Reprocess queues (priority 20) get twice the share of forwards queues.

On the leader, every processor discovers and enqueues blocks in its own loop, with its own backpressure check, stale block check and gap scan, so a long enqueue batch in one processor never delays another.

## Embedded Mode (Library Usage)

The execution-processor can be embedded as a library within an execution client, providing direct data access without JSON-RPC overhead.

### Implementing DataSource

```go
import (
    "context"
    "math/big"

    "github.com/ethereum/go-ethereum/core/types"
    "github.com/ethpandaops/execution-processor/pkg/ethereum/execution"
)

type MyDataSource struct {
    client *MyExecutionClient
}

func (ds *MyDataSource) BlockNumber(ctx context.Context) (*uint64, error) {
    num := ds.client.CurrentBlock()
    return &num, nil
}

func (ds *MyDataSource) BlockByNumber(ctx context.Context, number *big.Int) (*types.Block, error) {
    return ds.client.GetBlock(number), nil
}

func (ds *MyDataSource) BlockReceipts(ctx context.Context, number *big.Int) ([]*types.Receipt, error) {
    return ds.client.GetBlockReceipts(number), nil
}

func (ds *MyDataSource) TransactionReceipt(ctx context.Context, hash string) (*types.Receipt, error) {
    return ds.client.GetReceipt(hash), nil
}

func (ds *MyDataSource) DebugTraceTransaction(
    ctx context.Context,
    hash string,
    blockNumber *big.Int,
    opts execution.TraceOptions,
) (*execution.TraceTransaction, error) {
    return ds.client.TraceTransaction(hash, opts), nil
}

func (ds *MyDataSource) ChainID() int64 {
    return ds.client.ChainID()
}

func (ds *MyDataSource) ClientType() string {
    return "my-client/1.0.0"
}

func (ds *MyDataSource) IsSynced() bool {
    return ds.client.IsSynced()
}
```

### Creating an Embedded Pool

```go
import (
    "github.com/ethpandaops/execution-processor/pkg/ethereum"
    "github.com/ethpandaops/execution-processor/pkg/ethereum/execution"
)

// Create embedded node with your data source
dataSource := &MyDataSource{client: myClient}
node := execution.NewEmbeddedNode(log, "embedded", dataSource)

// Create pool with the embedded node
pool := ethereum.NewPoolWithNodes(log, "processor", []execution.Node{node}, nil)
pool.Start(ctx)

// Mark ready when your client is synced and ready to serve data
node.MarkReady(ctx)
```

### Embedded vs RPC Mode

| Aspect | RPC Mode | Embedded Mode |
|--------|----------|---------------|
| Data Access | JSON-RPC over HTTP | Direct function calls |
| Readiness | Auto-detected via RPC health checks | Host calls MarkReady() |
| Performance | Network + serialization overhead | Zero serialization overhead |
| Use Case | External execution clients | Library integration |

## Manual Block Queue API

The execution processor provides an HTTP API for manually queuing blocks for reprocessing. This is useful for fixing data issues or reprocessing specific blocks.

### Enable the API

Add the API server address to your configuration:

```yaml
apiAddr: ":8080"  # Optional API server address
```

### Queue a Single Block

```bash
# Queue block 12345 for transaction_structlog processing
curl -X POST http://localhost:8080/api/v1/queue/block/transaction_structlog/12345

# Response:
{
  "status": "queued",
  "block_number": 12345,
  "processor": "transaction_structlog",
  "queue": "process:forwards",
  "transaction_count": 150,
  "tasks_created": 150
}
```

### Queue Multiple Blocks

```bash
# Queue blocks 12345-12350 for reprocessing
curl -X POST http://localhost:8080/api/v1/queue/blocks/transaction_structlog \
  -H "Content-Type: application/json" \
  -d '{
    "blocks": [12345, 12346, 12347, 12348, 12349, 12350]
  }'

# Response:
{
  "status": "queued",
  "processor": "transaction_structlog",
  "queue": "process:forwards",
  "summary": {
    "total": 6,
    "queued": 6,
    "skipped": 0,
    "failed": 0
  },
  "results": [
    {
      "block_number": 12345,
      "status": "queued",
      "transaction_count": 150,
      "tasks_created": 150
    },
    ...
  ]
}
```

### Important Notes

- The API works on any node (leader or non-leader)
- Blocks are queued using the node's current processing mode (forwards/backwards)
- Maximum 1000 blocks per bulk request
- Allows reprocessing of already processed blocks
- `{processor}` is any enabled processor: `transaction_structlog`, `transaction_structlog_agg`, `transaction_simple` or a cryo processor (from v0.5.1; earlier versions accepted only `transaction_structlog`)
- Each API call creates new tasks (calling multiple times will create duplicates)

## Structlog Return Data

From v0.3.0 the `structlog` processor writes `return_data` only on the first opcode a frame executes after a `CALL`, `CALLCODE`, `DELEGATECALL`, `STATICCALL`, `CREATE` or `CREATE2` returns. The value is the return-data buffer that call left in the frame: the callee's output after a call that succeeded or reverted, the revert data after a reverted create, and `NULL` when the buffer is empty. Every other row has `return_data = NULL`.

Earlier versions wrote the buffer on every opcode. A buffer stays live until the next call returns, so that form repeated it across every opcode in between: mainnet tx `0xa121687c…` (block 26036079) repeats a 394,464-byte buffer on 468,867 opcodes, about 370GB of hex. The new form stores it once. No information is lost: the buffer at any opcode is the `return_data` of the latest row in the same `call_frame_id` whose previous row in that frame is a call or create, or empty if there is none.

To recover the buffer for each opcode of one transaction without copying it per row, resolve each opcode to the row that holds its buffer:

```sql
WITH ops AS (
    SELECT
        index,
        call_frame_id,
        lagInFrame(operation) OVER (PARTITION BY call_frame_id ORDER BY index ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
            IN ('CALL', 'CALLCODE', 'DELEGATECALL', 'STATICCALL', 'CREATE', 'CREATE2') AS after_call
    FROM canonical_execution_transaction_structlog FINAL
    WHERE meta_network_name = 'mainnet' AND block_number = {block:UInt64} AND transaction_hash = {tx:String}
      AND operation != '' -- skip synthetic EOA frame rows
)
SELECT
    index,
    last_value(if(after_call, index, NULL)) OVER (PARTITION BY call_frame_id ORDER BY index ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        AS return_data_index -- join to the row with this index for the buffer; NULL means empty
FROM ops
ORDER BY index
```

`call_to_address` holds the target of a `CALL`, `CALLCODE`, `DELEGATECALL` or `STATICCALL`, and for `CREATE`/`CREATE2` the address the constructor deployed (zero address if the create failed). A call to an account without code (an EOA) runs no opcodes, so the processor adds a row for the frame it opens: same `index` as the `CALL`, `depth + 1`, its own `call_frame_id`, empty `operation` and `synthetic = true`. From v0.4.0 `synthetic` is part of the table's sorting key (xatu migration `023_structlog_synthetic_key`); without it the two rows share a key and one is lost on merge, so the table needs that migration before this processor writes to it.

In RPC mode the processor streams the structlog trace with return data disabled and takes each call's output from a second, frame-only tracer pass, so neither the node response nor processor memory grows with opcode count. A transaction that cannot be traced is retried `maxTaskRetries` times and then archived (`execution_processor_tasks_archived_total`, logged with its hash); it is never marked complete without its rows.

## Structlog Aggregation

The `structlog_agg` processor aggregates per-opcode structlog data into call frame rows suitable for ClickHouse storage. It produces two types of rows per call frame:

- **Summary row** (`operation=""`): Frame-level metadata including gas totals, call type, target address, intrinsic gas, and gas refund
- **Per-opcode rows** (`operation="SLOAD"` etc.): Gas and count aggregated by opcode within each frame

### Intrinsic Gas

The root summary row's `intrinsic_gas` is computed from the transaction alone, at the prices of the fork its block runs under:

| Charge | Before Amsterdam | From Amsterdam (Glamsterdam) |
|--------|------------------|------------------------------|
| Every transaction | 21000 | 12000 (EIP-2780) |
| Contract creation | +32000 | +12000 (EIP-8038) |
| Call to an account other than the sender | 0 | +3000, and +6000 more if it sends value (EIP-2780) |
| Calldata, per zero / nonzero byte | 4 / 16 | 4 / 16 |
| Initcode of a creation, per word (EIP-3860) | 2 | 2 |
| Access list, per address / storage key | 2400 / 1900 (EIP-2930) | 4180 / 4048 (EIP-8038, EIP-7981) |
| EIP-7702 authorization | 25000 | 7816 (EIP-8037) |

With the root row's `gas_cumulative` and `gas_refund`, the receipt's gas used is:

```
used        = intrinsic_gas + gas_cumulative
receipt_gas = max(used - min(gas_refund, used / 5), floor)
```

The calldata floor is `21000 + 10 * (zero_bytes + 4 * nonzero_bytes)` before Amsterdam (EIP-7623). From Amsterdam it is the first three rows of the table plus 64 per byte of calldata and of the access list, 20 bytes per address and 32 per storage key (EIP-7976, EIP-7981).

A transaction that halts exceptionally (out of gas, invalid opcode) burns its remaining gas, which `gas_cumulative` leaves out. Before Amsterdam it also leaves out the code deposit of a top-level contract creation, 200 gas per deployed byte. Earlier versions derived `intrinsic_gas` from the trace's gas used, which made it too high by the refund on embedded (erigone) traces.

### State Gas

From Amsterdam, creating state costs state gas on top of execution gas (EIP-8037). `state_gas` is the part of a row's `gas` that is state gas, so execution gas is `gas - state_gas`. It is NULL before Amsterdam.

An Amsterdam transaction also pays for things outside its opcodes: its EIP-7702 authorizations, the account it creates, loading a delegated recipient's code, the code deposit of a contract creation, and a precompile it is sent straight to. The root summary row's `gas`, `gas_cumulative` and `state_gas` include them, so its `gas` can be more than the sum of its per-opcode rows, and a plain transfer that creates its recipient has 183600 in all three.

Only erigone's tracer reports state gas and which fork it ran. A processor tracing over RPC leaves `state_gas` NULL and prices every block as before Amsterdam. The table needs xatu's migration adding the column before this version writes to it.

### Precompile Calls

A call into a precompile runs no opcodes, so the aggregator adds a summary row for the frame it opens, like a call to an account without code. A transaction sent straight to a precompile has only its root row. That summary row, and no other row, fills three columns:

| Column | Description |
|--------|-------------|
| `precompile_success` | The precompile's own outcome: false when it failed (malformed input, out of gas) or the call failed before it ran. A caller that later reverts does not change it |
| `precompile_input_size` | Length of the call's input in bytes |
| `precompile_input` | `0x`-prefixed hex of the bytes a modexp (`0x05`) call reads: the 96 bytes of base, exponent and modulus lengths, then base, exponent and modulus, each capped at 1,024 bytes (3,168 at most). NULL for other precompiles and in RPC mode |

`precompile_success` is not whether a check passed. ecrecover (`0x01`) and P256VERIFY (`0x100`) succeed with empty output on an invalid signature. The bn254 (`0x08`) and BLS12-381 (`0x0f`) pairings succeed with a zero word when the pairing check fails. KZG point evaluation (`0x0a`) fails on an invalid proof.

A modexp input shorter than its lengths is read as if padded with zeros, so a parser must pad it the same way. From Osaka a length above 1,024 fails (EIP-7823), and before it such a call keeps only part of what follows, so its modulus can be cut short.

In embedded mode erigone's tracer records each call into a precompile of the active fork, with its outcome, input and exact gas, so a call to `0x100` before Osaka (an empty account then) is not a precompile frame. In RPC mode the processor takes the outcome from the value the call pushed and the input size from its `argsLength`, decides precompiles by address, and infers their gas from the call's. Deciding by address treats a call to a precompile address before its fork (`0x100` before Osaka) as a precompile call. The inferred gas includes any value transfer cost and memory expansion.

The columns are NULL on a precompile frame when the trace did not report the call: RPC traces without stacks, and rows written before this version. A census over blocks processed before then undercounts until they are reprocessed. The table needs xatu's migration adding these columns before this version writes to it.

### Resource Gas Decomposition

The aggregator computes building-block columns that enable downstream SQL to decompose EVM gas into resource categories (compute, memory, storage access):

| Column | Description |
|--------|-------------|
| `memory_words_sum_before` | SUM(ceil(memory_bytes/32)) before each opcode |
| `memory_words_sum_after` | SUM(ceil(memory_bytes/32)) after each opcode |
| `memory_words_sq_sum_before` | SUM(words_before^2) for quadratic cost extraction |
| `memory_words_sq_sum_after` | SUM(words_after^2) for quadratic cost extraction |
| `cold_access_count` | Number of cold storage/account accesses (EIP-2929, EIP-8038) |

These columns are computed by two functions in the `structlog` package:

- **`ComputeMemoryWords`**: Derives per-opcode memory size in 32-byte words using the pending-index technique. Handles depth transitions and RETURN/REVERT last-in-frame expansion via stack operands.
- **`ClassifyColdAccess`**: Classifies each opcode's cold vs warm access using gas values, memory expansion costs, and range-based detection. Supports both embedded mode (pre-computed tracer fields) and RPC mode (stack-based fallbacks).

### Gas Computation Pipeline

```
StructLogs -> ComputeGasUsed -> ComputeGasSelf -> ComputeMemoryWords -> ClassifyColdAccess
                                                                              |
                                                                              v
                                                                     ProcessStructlog (per opcode)
                                                                              |
                                                                              v
                                                                     Finalize -> CallFrameRows
```

## cryo Datasets

The `cryo` processors collect the 16 `canonical_execution_*` datasets by
invoking [cryo](https://github.com/paradigmxyz/cryo) as a subprocess, decoding
the parquet it writes, and inserting the rows columnar via ch-go.

### Groups

A **group** is one cryo invocation. Because a single invocation can emit many
datasets at once, grouping is the difference between ~628ms and ~101ms of RPC
work per block. The group is also the unit of progress: one invocation succeeds
or fails as a whole, so one `admin.execution_block` row represents one thing
that actually happened.

Each dataset needs exactly one source RPC method, which gives the natural
grouping:

| RPC method | datasets |
| --- | --- |
| `eth_getBlockByNumber` | blocks, transactions |
| `eth_getLogs` | logs, erc20_transfers, erc721_transfers |
| `trace_block` | traces, native_transfers, contracts, address_appearances |
| `debug_traceBlockByNumber` | balance_reads, nonce_reads, storage_reads, four_byte_counts |
| `trace_replayBlockTransactions` | balance_diffs, nonce_diffs, storage_diffs |

Collecting all of them in one group is cheapest. Splitting into the five above
lets datasets be cut over independently, at ~50% more RPC work per block and
five times the ledger rows.

**The group name is permanent.** It is the `processor` column in
`admin.execution_block`, so renaming a group orphans its progress and moving a
datatype between groups requires a re-seed.

### Datatypes are not dataset names

`datatypes` are cryo command-line arguments. Most name one dataset, but
`state_diffs` is a single argument yielding `balance_diffs`, `nonce_diffs` and
`storage_diffs` — naming those three individually in one invocation fails inside
cryo with `Collect failed: schema not provided`.

### internal_index

Fourteen of the sixteen tables carry an `internal_index` column. It is not a
dedup tiebreak: ClickHouse preserves neither insertion order nor, through a
Distributed table, any recoverable order at all, so this column is the only
record of the sequence cryo produced — the order of traces, logs and storage
reads within a transaction.

It is a 1-based counter per transaction hash assigned in parquet file order.
Rows are never sorted or reordered during decode, and a row cryo could not
attribute to a transaction is counted under the key it will be stored with
rather than skipped.

### Requirements

- The `cryo` binary on `PATH` (bundled into the image; override with
  `binaryPath`). Its version is checked at startup and exported as
  `execution_processor_cryo_build_info`.
- Writable scratch space. Each task creates a temp directory, runs cryo into it,
  decodes, and removes it. Orphans left by a `SIGKILL` are swept at startup.
- An execution node exposing `trace_*` and `debug_*` (reth or erigon). Note the
  `debug_traceBlockByNumber`-derived datasets differ slightly between clients, so
  keep a deployment on one client family.

## Architecture

### Leader Election
- Redis-based distributed leader election
- Automatic failover and coordination
- Mode-specific leader keys (`execution-processor:leader:{network}:{mode}`)

### Resource Management
- Chunked processing (100 items per transaction)
- Memory leak prevention with explicit GC
- Connection pooling and proper cleanup
- Transaction atomicity with rollback support

### Error Handling
- Graceful handling of chain head scenarios
- Retry logic for transient failures
- Comprehensive logging and metrics

## Monitoring

- **Metrics**: Prometheus metrics on `:9090` (default)
- **Health Check**: Optional health endpoint
- **Profiling**: Optional pprof server
- **Logging**: Configurable log levels (trace, debug, info, warn, error)

## Development

```bash
# Run tests
go test ./...

# Run with race detector
go test ./... --race

# Build
go build .
```

## License

See LICENSE file.
