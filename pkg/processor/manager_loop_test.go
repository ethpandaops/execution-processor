package processor

import (
	"context"
	"fmt"
	"strings"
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

// staleTestProcessors returns the config that enables each processor, by name.
func staleTestProcessors(t *testing.T) map[string]func(*Config) {
	t.Helper()

	clickhouseConfig := clickhouse.Config{Addr: "127.0.0.1:1"}
	cryoTempDir := t.TempDir()

	return map[string]func(*Config){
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
	}
}

// newStaleTestManager creates a manager with one processor and stale detection after threshold.
func newStaleTestManager(t *testing.T, name string, enable func(*Config), threshold time.Duration) (*Manager, tracker.BlockProcessor) {
	t.Helper()

	m, _ := newLoopTestManager(t, map[string]tracker.BlockProcessor{})
	m.config.StaleBlockDetection = StaleBlockDetectionConfig{Enabled: true, StaleThreshold: threshold, CheckInterval: time.Hour}
	enable(m.config)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, m.initializeProcessors(cancelled), context.Canceled, "the processor cannot reach ClickHouse and the context is cancelled, so initialization stops after creating it")

	processor := m.processors[name]
	require.NotNil(t, processor)

	return m, processor
}

// TestStaleThresholdComesFromConfig checks stale detection clears each processor's blocks after the configured staleThreshold, not the 5m default.
func TestStaleThresholdComesFromConfig(t *testing.T) {
	t.Parallel()

	for name, enable := range staleTestProcessors(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m, processor := newStaleTestManager(t, name, enable, time.Second)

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

// TestBlockIsNotStaleUntilItsTasksStopMakingProgress checks a block keeps its tracking while its task waits in a full
// queue and after the task starts, and loses it once the task has run for the threshold without finishing.
func TestBlockIsNotStaleUntilItsTasksStopMakingProgress(t *testing.T) {
	t.Parallel()

	const (
		block     = 100
		threshold = 3 * time.Second
	)

	for name, enable := range staleTestProcessors(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m, processor := newStaleTestManager(t, name, enable, threshold)

			ctx := context.Background()
			completion := processor.GetCompletionTracker()
			queue := tracker.PrefixedProcessForwardsQueue(name, m.redisPrefix)

			client := asynq.NewClient(redisconn.ConnOpt(m.redisClient))
			defer client.Close()

			_, err := client.Enqueue(asynq.NewTask("trace", nil), asynq.Queue(queue))
			require.NoError(t, err)

			require.NoError(t, completion.RegisterBlock(ctx, block, 1, m.network.Name, name, m.config.Mode, queue))

			tracked := func() bool {
				m.checkStaleBlocks(ctx, name, processor)

				has, trackErr := completion.HasBlockTracking(ctx, block, m.network.Name, name, m.config.Mode)
				require.NoError(t, trackErr)

				return has
			}

			require.Never(t, func() bool { return !tracked() }, threshold+2*time.Second, 200*time.Millisecond, "the block's task is still queued")

			_, err = m.asynqInspector.DeleteAllPendingTasks(queue)
			require.NoError(t, err)

			for taskType, handler := range processor.GetHandlers() {
				if strings.HasSuffix(taskType, "forwards") {
					payload := fmt.Sprintf(`{"block_number":%d,"network_name":%q,"processing_mode":%q}`, block, m.network.Name, m.config.Mode)
					require.Error(t, handler(ctx, asynq.NewTask(taskType, []byte(payload))), "there is no node, so the task starts and doesn't finish")
				}
			}

			require.True(t, tracked(), "the block's task has only just started")
			require.Eventually(t, func() bool { return !tracked() }, 10*time.Second, 100*time.Millisecond, "the task never finished")
		})
	}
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
