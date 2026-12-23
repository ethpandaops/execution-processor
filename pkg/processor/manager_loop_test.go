package processor

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/execution-processor/pkg/clickhouse"
	"github.com/ethpandaops/execution-processor/pkg/ethereum"
	"github.com/ethpandaops/execution-processor/pkg/processor/cryo"
	"github.com/ethpandaops/execution-processor/pkg/processor/tracker"
	transaction_simple "github.com/ethpandaops/execution-processor/pkg/processor/transaction/simple"
	transaction_structlog "github.com/ethpandaops/execution-processor/pkg/processor/transaction/structlog"
	transaction_structlog_agg "github.com/ethpandaops/execution-processor/pkg/processor/transaction/structlog_agg"
	redisconn "github.com/ethpandaops/execution-processor/pkg/redis"
	"github.com/ethpandaops/execution-processor/pkg/state"
)

// countingProcessor counts ProcessNextBlock calls; with hold set, each call blocks until hold closes or ctx ends.
type countingProcessor struct {
	tracker.BlockProcessor

	calls atomic.Int64
	hold  chan struct{}
}

func (p *countingProcessor) ProcessNextBlock(ctx context.Context) error {
	p.calls.Add(1)

	if p.hold != nil {
		select {
		case <-p.hold:
		case <-ctx.Done():
		}
	}

	return nil
}

func (p *countingProcessor) Stop(context.Context) error {
	return nil
}

func (p *countingProcessor) GetQueues() []tracker.QueueInfo {
	return []tracker.QueueInfo{{Name: tracker.ProcessForwardsQueue("counting")}}
}

func newLoopTestManager(t *testing.T, processors map[string]tracker.BlockProcessor) (*Manager, *miniredis.Miniredis) {
	t.Helper()

	log := logrus.New()
	log.SetLevel(logrus.PanicLevel)

	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})

	inspector := asynq.NewInspector(redisconn.ConnOpt(rc))

	t.Cleanup(func() {
		_ = inspector.Close()
		_ = rc.Close()
	})

	stateManager, err := state.NewManager(log, &state.Config{
		Storage: state.StorageConfig{Config: clickhouse.Config{Addr: "127.0.0.1:1"}, Table: "loop_test"},
	})
	require.NoError(t, err)

	return &Manager{
		log: log,
		config: &Config{
			Interval:               10 * time.Millisecond,
			Mode:                   tracker.FORWARDS_MODE,
			MaxProcessQueueSize:    1000,
			BackpressureHysteresis: 0.8,
			StaleBlockDetection:    StaleBlockDetectionConfig{CheckInterval: time.Hour},
			GapDetection:           GapDetectionConfig{ScanInterval: time.Hour},
		},
		pool:                ethereum.NewPoolWithNodes(log, "loop_test", nil, nil),
		state:               stateManager,
		processors:          processors,
		redisClient:         rc,
		asynqInspector:      inspector,
		network:             &ethereum.Network{Name: "loop_test"},
		isLeader:            true,
		stopChan:            make(chan struct{}),
		queueHighWaterMarks: map[string]int{},
	}, mr
}

// TestBlockProcessingDoesNotWaitOnSlowProcessor checks one processor's long ProcessNextBlock never holds up another's.
func TestBlockProcessingDoesNotWaitOnSlowProcessor(t *testing.T) {
	slow := &countingProcessor{hold: make(chan struct{})}
	fast := &countingProcessor{}

	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{"slow": slow, "fast": fast})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		m.runBlockProcessing(ctx, stop)
	}()

	require.Eventually(t, func() bool { return fast.calls.Load() >= 20 }, 10*time.Second, 10*time.Millisecond,
		"fast processor made %d calls while slow was busy", fast.calls.Load())
	require.Equal(t, int64(1), slow.calls.Load())

	close(slow.hold)

	require.Eventually(t, func() bool { return slow.calls.Load() >= 2 }, 10*time.Second, 10*time.Millisecond)

	close(stop)

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("block processing did not stop")
	}
}

// TestBlockProcessingStopsWhileProcessorIsBusy checks stop and cancellation end every processor loop.
func TestBlockProcessingStopsWhileProcessorIsBusy(t *testing.T) {
	slow := &countingProcessor{hold: make(chan struct{})}
	fast := &countingProcessor{}

	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{"slow": slow, "fast": fast})

	ctx, cancel := context.WithCancel(context.Background())
	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		m.runBlockProcessing(ctx, stop)
	}()

	require.Eventually(t, func() bool { return slow.calls.Load() == 1 && fast.calls.Load() > 0 }, 10*time.Second, 10*time.Millisecond)

	close(stop)
	cancel()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("block processing did not stop")
	}

	calls := fast.calls.Load()

	time.Sleep(50 * time.Millisecond)
	require.Equal(t, calls, fast.calls.Load(), "fast processor kept running after stop")
}

// TestHasProcessorMatchesRegisteredProcessors checks the manual queue API accepts every enabled processor, not only transaction_structlog.
func TestHasProcessorMatchesRegisteredProcessors(t *testing.T) {
	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{"transaction_structlog_agg": &countingProcessor{}})

	require.True(t, m.HasProcessor("transaction_structlog_agg"))
	require.False(t, m.HasProcessor("transaction_structlog"))
}

// TestQueueChecksReuseRedisConnection checks the backpressure check and queue monitoring reuse one Redis connection instead of dialing per call.
func TestQueueChecksReuseRedisConnection(t *testing.T) {
	m, mr := newLoopTestManager(t, map[string]tracker.BlockProcessor{"counting": &countingProcessor{}})

	ctx := context.Background()

	m.shouldSkipBlockProcessing(ctx, "counting")
	m.monitorQueues(ctx)

	connections := mr.TotalConnectionCount()

	for range 10 {
		m.shouldSkipBlockProcessing(ctx, "counting")
		m.monitorQueues(ctx)
	}

	require.Equal(t, connections, mr.TotalConnectionCount())
}

// TestStaleThresholdComesFromConfig checks stale detection clears each processor's blocks after the configured staleThreshold, not the 5m default.
func TestStaleThresholdComesFromConfig(t *testing.T) {
	t.Parallel()

	clickhouseConfig := clickhouse.Config{Addr: "127.0.0.1:1"}
	cryoTempDir := t.TempDir()

	for name, enable := range map[string]func(*Config){
		transaction_structlog.ProcessorName: func(c *Config) {
			c.TransactionStructlog = transaction_structlog.Config{Enabled: true, Table: "t", Config: clickhouseConfig}
		},
		transaction_simple.ProcessorName: func(c *Config) {
			c.TransactionSimple = transaction_simple.Config{Enabled: true, Table: "t", Config: clickhouseConfig}
		},
		transaction_structlog_agg.ProcessorName: func(c *Config) {
			c.TransactionStructlogAgg = transaction_structlog_agg.Config{Enabled: true, Table: "t", Config: clickhouseConfig}
		},
		"cryo_blocks": func(c *Config) {
			c.Cryo = cryo.Config{
				Enabled: true,
				Config:  clickhouseConfig,
				TempDir: cryoTempDir,
				Groups:  []cryo.GroupConfig{{Name: "blocks", Enabled: true, Datatypes: []string{"blocks"}}},
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{})
			m.config.StaleBlockDetection = StaleBlockDetectionConfig{Enabled: true, StaleThreshold: time.Second, CheckInterval: time.Hour}
			enable(m.config)

			cancelled, cancel := context.WithCancel(context.Background())
			cancel()

			require.ErrorIs(t, m.initializeProcessors(cancelled), context.Canceled, "the processor cannot reach ClickHouse and the context is cancelled, so initialization stops after creating it")

			processor := m.processors[name]
			require.NotNil(t, processor)

			ctx := context.Background()
			completion := processor.GetCompletionTracker()

			require.NoError(t, completion.RegisterBlock(ctx, 100, 1, m.network.Name, name, m.config.Mode, "queue"))

			require.Eventually(t, func() bool {
				m.checkStaleBlocks(ctx, name, processor)

				tracked, err := completion.HasBlockTracking(ctx, 100, m.network.Name, name, m.config.Mode)

				return err == nil && !tracked
			}, 10*time.Second, 100*time.Millisecond, "block was not cleared as stale")
		})
	}
}

// TestBlockWaitingInFullQueueKeepsTracking checks a block whose tasks still wait behind older ones is not stale, and is once they started and made no progress.
func TestBlockWaitingInFullQueueKeepsTracking(t *testing.T) {
	t.Parallel()

	const (
		name  = transaction_structlog_agg.ProcessorName
		block = 100
	)

	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{})
	m.config.StaleBlockDetection = StaleBlockDetectionConfig{Enabled: true, StaleThreshold: time.Second, CheckInterval: time.Hour}
	m.config.TransactionStructlogAgg = transaction_structlog_agg.Config{Enabled: true, Table: "t", Config: clickhouse.Config{Addr: "127.0.0.1:1"}}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, m.initializeProcessors(cancelled), context.Canceled)

	ctx := context.Background()
	processor := m.processors[name]
	completion := processor.GetCompletionTracker()
	queue := tracker.PrefixedProcessForwardsQueue(name, m.redisPrefix)

	client := asynq.NewClient(redisconn.ConnOpt(m.redisClient))
	defer client.Close()

	for _, id := range []string{"older block", "this block"} {
		_, err := client.Enqueue(asynq.NewTask("trace", nil), asynq.Queue(queue), asynq.TaskID(id))
		require.NoError(t, err)
	}

	require.NoError(t, completion.RegisterBlock(ctx, block, 1, m.network.Name, name, m.config.Mode, queue))

	tracked := func() bool {
		m.checkStaleBlocks(ctx, name, processor)

		has, err := completion.HasBlockTracking(ctx, block, m.network.Name, name, m.config.Mode)
		require.NoError(t, err)

		return has
	}

	require.Never(t, func() bool { return !tracked() }, 3*time.Second, 200*time.Millisecond, "the block's task is still queued")

	_, err := m.asynqInspector.DeleteAllPendingTasks(queue)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return !tracked() }, 10*time.Second, 100*time.Millisecond, "no task of the block is left to wait for")
}

// TestLeadershipGainedDuringStopStartsNoProcessing checks a node that becomes leader once Stop has begun starts no processing loop, since Stop would never end it.
func TestLeadershipGainedDuringStopStartsNoProcessing(t *testing.T) {
	processor := &countingProcessor{}

	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{"counting": processor})
	m.isLeader = false

	require.NoError(t, m.Stop(context.Background()))

	ctx, cancel := context.WithCancel(context.Background())

	m.handleLeadershipGain(ctx)

	require.Never(t, func() bool { return processor.calls.Load() > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a processing loop started after Stop")

	cancel()
	m.wg.Wait()
}
