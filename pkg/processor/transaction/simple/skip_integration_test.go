//go:build integration

package simple_test

import (
	"context"
	"math/big"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/execution-processor/internal/testutil"
	"github.com/ethpandaops/execution-processor/pkg/clickhouse"
	"github.com/ethpandaops/execution-processor/pkg/common"
	"github.com/ethpandaops/execution-processor/pkg/ethereum"
	"github.com/ethpandaops/execution-processor/pkg/ethereum/execution"
	transaction_simple "github.com/ethpandaops/execution-processor/pkg/processor/transaction/simple"
	"github.com/ethpandaops/execution-processor/pkg/state"
)

type emptyBlock struct{ number uint64 }

func (b emptyBlock) Number() *big.Int                    { return new(big.Int).SetUint64(b.number) }
func (emptyBlock) Hash() execution.Hash                  { return execution.Hash{} }
func (emptyBlock) ParentHash() execution.Hash            { return execution.Hash{} }
func (emptyBlock) BaseFee() *big.Int                     { return nil }
func (emptyBlock) Transactions() []execution.Transaction { return nil }

// TestProcessBlockSkipsRecentlyProcessedBlockWithoutError checks a block processed moments ago is skipped and counted, not reported as a failure.
func TestProcessBlockSkipsRecentlyProcessedBlockWithoutError(t *testing.T) {
	ctx := context.Background()

	log := logrus.New()
	log.SetLevel(logrus.PanicLevel)

	conn := testutil.NewClickHouseContainer(t)
	chConfig := clickhouse.Config{Addr: conn.Addr(), Database: conn.Database, Username: conn.Username, Password: conn.Password}

	setupConfig := chConfig
	setupConfig.SetDefaults()

	setup, err := clickhouse.New(&setupConfig)
	require.NoError(t, err)
	require.NoError(t, setup.Start())

	t.Cleanup(func() { _ = setup.Stop() })

	require.NoError(t, setup.Execute(ctx, `
		CREATE TABLE execution_block (
			updated_date_time DateTime64(3),
			block_number UInt64,
			processor String,
			meta_network_name String,
			complete UInt8,
			task_count UInt32
		) ENGINE = ReplacingMergeTree(updated_date_time)
		ORDER BY (processor, meta_network_name, block_number)`))

	stateManager, err := state.NewManager(log, &state.Config{
		Storage: state.StorageConfig{Config: chConfig, Table: "execution_block"},
	})
	require.NoError(t, err)
	require.NoError(t, stateManager.Start(ctx))

	t.Cleanup(func() { _ = stateManager.Stop(ctx) })

	redisClient, _ := testutil.NewMiniredisClient(t)

	network := &ethereum.Network{Name: "skip_test"}

	processor, err := transaction_simple.New(&transaction_simple.Dependencies{
		Log:         log,
		Network:     network,
		State:       stateManager,
		RedisClient: redisClient,
	}, &transaction_simple.Config{Enabled: true, Table: "execution_transaction", Config: chConfig})
	require.NoError(t, err)

	require.NoError(t, stateManager.MarkBlockEnqueued(ctx, 100, 1, network.Name, transaction_simple.ProcessorName))

	skipped := common.BlockProcessingSkipped.WithLabelValues(network.Name, transaction_simple.ProcessorName, "recently_processed")
	skips := func() float64 {
		var m dto.Metric
		require.NoError(t, skipped.Write(&m))

		return m.GetCounter().GetValue()
	}

	before := skips()

	require.NoError(t, processor.ProcessBlock(ctx, emptyBlock{number: 100}))
	require.InDelta(t, before+1, skips(), 0)
}
