package structlog_agg

import (
	"context"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/ClickHouse/ch-go"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"

	"github.com/ethpandaops/execution-processor/pkg/clickhouse"
	"github.com/ethpandaops/execution-processor/pkg/common"
	"github.com/ethpandaops/execution-processor/pkg/ethereum"
	"github.com/ethpandaops/execution-processor/pkg/processor/tracker"
	"github.com/ethpandaops/execution-processor/pkg/rowbuffer"
	"github.com/ethpandaops/execution-processor/pkg/state"
)

const (
	metricsUpdateInterval = 15 * time.Second
)

// Compile-time interface compliance check.
var _ tracker.BlockProcessor = (*Processor)(nil)

// Dependencies contains the dependencies needed for the processor.
type Dependencies struct {
	Log            logrus.FieldLogger
	Pool           *ethereum.Pool
	Network        *ethereum.Network
	State          *state.Manager
	AsynqClient    *asynq.Client
	AsynqInspector *asynq.Inspector
	RedisClient    *redis.Client
	RedisPrefix    string
	// StaleThreshold is how long a block may stay pending before stale detection clears its tracking; zero means tracker.DefaultStaleThreshold.
	StaleThreshold time.Duration
}

// insertRow wraps CallFrameRow with additional context needed for batched inserts.
type insertRow struct {
	Frame       CallFrameRow
	BlockNumber uint64
	TxHash      string
	TxIndex     uint32
	UpdatedAt   time.Time
	Network     string
}

// Processor handles transaction structlog_agg processing.
type Processor struct {
	log            logrus.FieldLogger
	pool           *ethereum.Pool
	stateManager   *state.Manager
	clickhouse     clickhouse.ClientInterface
	config         *Config
	network        *ethereum.Network
	asynqClient    *asynq.Client
	asynqInspector *asynq.Inspector
	processingMode string
	redisPrefix    string

	// Row buffer for batched ClickHouse inserts
	rowBuffer *rowbuffer.Buffer[insertRow]

	// Embedded limiter for shared blocking/completion logic
	*tracker.Limiter

	// Block completion tracker for SET-based task deduplication
	completionTracker *tracker.BlockCompletionTracker

	// Background metrics worker fields
	metricsStop      chan struct{}
	metricsWg        sync.WaitGroup
	metricsStarted   bool
	metricsStartedMu sync.Mutex
}

// New creates a new transaction structlog_agg processor.
func New(deps *Dependencies, config *Config) (*Processor, error) {
	// Create a copy of the embedded config and set processor-specific values
	clickhouseConfig := config.Config
	clickhouseConfig.Network = deps.Network.Name
	clickhouseConfig.Processor = ProcessorName

	clickhouseClient, err := clickhouse.New(&clickhouseConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create clickhouse client for transaction_structlog_agg: %w", err)
	}

	// Set default for MaxPendingBlockRange
	if config.MaxPendingBlockRange <= 0 {
		config.MaxPendingBlockRange = tracker.DefaultMaxPendingBlockRange
	}

	// Set buffer defaults
	if config.BufferMaxRows <= 0 {
		config.BufferMaxRows = DefaultBufferMaxRows
	}

	if config.BufferFlushInterval <= 0 {
		config.BufferFlushInterval = DefaultBufferFlushInterval
	}

	if config.MaxTaskRetries <= 0 {
		config.MaxTaskRetries = tracker.DefaultMaxTaskRetries
	}

	log := deps.Log.WithField("processor", ProcessorName)

	// Create the limiter for shared functionality
	limiter := tracker.NewLimiter(
		&tracker.LimiterDeps{
			Log:           log,
			StateProvider: deps.State,
			Network:       deps.Network.Name,
			Processor:     ProcessorName,
		},
		tracker.LimiterConfig{
			MaxPendingBlockRange: config.MaxPendingBlockRange,
		},
	)

	// Create the block completion tracker for SET-based task deduplication
	completionTracker := tracker.NewBlockCompletionTracker(
		deps.RedisClient,
		deps.RedisPrefix,
		log,
		deps.State,
		tracker.BlockCompletionTrackerConfig{
			StaleThreshold: deps.StaleThreshold,
			AutoRetryStale: true,
		},
	)

	processor := &Processor{
		log:               log,
		pool:              deps.Pool,
		stateManager:      deps.State,
		clickhouse:        clickhouseClient,
		config:            config,
		asynqClient:       deps.AsynqClient,
		asynqInspector:    deps.AsynqInspector,
		processingMode:    tracker.FORWARDS_MODE, // Default mode
		redisPrefix:       deps.RedisPrefix,
		Limiter:           limiter,
		completionTracker: completionTracker,
	}

	processor.network = deps.Network

	// Create the row buffer with the flush function
	processor.rowBuffer = rowbuffer.New(
		rowbuffer.Config{
			MaxRows:       config.BufferMaxRows,
			FlushInterval: config.BufferFlushInterval,
			Network:       deps.Network.Name,
			Processor:     ProcessorName,
			Table:         config.Table,
		},
		processor.flushRows,
		log,
	)

	processor.log.WithFields(logrus.Fields{
		"network":                 processor.network.Name,
		"max_pending_block_range": config.MaxPendingBlockRange,
		"buffer_max_rows":         config.BufferMaxRows,
		"buffer_flush_interval":   config.BufferFlushInterval,
	}).Info("Detected network")

	return processor, nil
}

// Start starts the processor.
func (p *Processor) Start(ctx context.Context) error {
	// Start the ClickHouse client
	if err := p.clickhouse.Start(); err != nil {
		return fmt.Errorf("failed to start ClickHouse client: %w", err)
	}

	// Start the row buffer
	if err := p.rowBuffer.Start(ctx); err != nil {
		return fmt.Errorf("failed to start row buffer: %w", err)
	}

	// Start the background metrics worker
	p.startMetricsWorker()

	p.log.Info("Transaction structlog_agg processor ready")

	return nil
}

// Stop stops the processor.
func (p *Processor) Stop(ctx context.Context) error {
	p.log.Info("Stopping transaction structlog_agg processor")

	// Stop the background metrics worker
	p.stopMetricsWorker()

	// Stop the row buffer first (flushes remaining rows)
	if err := p.rowBuffer.Stop(ctx); err != nil {
		p.log.WithError(err).Error("Failed to stop row buffer")
	}

	// Stop the ClickHouse client
	return p.clickhouse.Stop()
}

// Name returns the processor name.
func (p *Processor) Name() string {
	return ProcessorName
}

// GetQueues returns the queues used by this processor.
func (p *Processor) GetQueues() []tracker.QueueInfo {
	return []tracker.QueueInfo{
		{
			Name:     tracker.PrefixedProcessReprocessForwardsQueue(ProcessorName, p.redisPrefix),
			Priority: 20, // Highest priority for reprocessed/orphaned blocks (forwards)
		},
		{
			Name:     tracker.PrefixedProcessReprocessBackwardsQueue(ProcessorName, p.redisPrefix),
			Priority: 15, // High priority for reprocessed/orphaned blocks (backwards)
		},
		{
			Name:     tracker.PrefixedProcessForwardsQueue(ProcessorName, p.redisPrefix),
			Priority: 10, // Medium priority for forwards processing
		},
		{
			Name:     tracker.PrefixedProcessBackwardsQueue(ProcessorName, p.redisPrefix),
			Priority: 5, // Lower priority for backwards processing
		},
	}
}

// GetHandlers returns the task handlers for this processor.
func (p *Processor) GetHandlers() map[string]asynq.HandlerFunc {
	return map[string]asynq.HandlerFunc{
		ProcessForwardsTaskType:  p.handleProcessForwardsTask,
		ProcessBackwardsTaskType: p.handleProcessBackwardsTask,
	}
}

// EnqueueTask enqueues a task to the specified queue; a task that keeps failing is archived after MaxTaskRetries.
func (p *Processor) EnqueueTask(ctx context.Context, task *asynq.Task, opts ...asynq.Option) error {
	maxRetries := tracker.DefaultMaxTaskRetries
	if p.config != nil && p.config.MaxTaskRetries > 0 {
		maxRetries = p.config.MaxTaskRetries
	}

	opts = append(opts, asynq.MaxRetry(maxRetries))

	_, err := p.asynqClient.EnqueueContext(ctx, task, opts...)

	return err
}

// SetProcessingMode sets the processing mode for the processor.
func (p *Processor) SetProcessingMode(mode string) {
	p.processingMode = mode
	p.log.WithField("mode", mode).Info("Processing mode updated")
}

// GetCompletionTracker returns the block completion tracker.
func (p *Processor) GetCompletionTracker() *tracker.BlockCompletionTracker {
	return p.completionTracker
}

// GetLimiter returns the block completion limiter.
func (p *Processor) GetLimiter() *tracker.Limiter {
	return p.Limiter
}

// getProcessForwardsQueue returns the prefixed process forwards queue name.
func (p *Processor) getProcessForwardsQueue() string {
	return tracker.PrefixedProcessForwardsQueue(ProcessorName, p.redisPrefix)
}

// getProcessBackwardsQueue returns the prefixed process backwards queue name.
func (p *Processor) getProcessBackwardsQueue() string {
	return tracker.PrefixedProcessBackwardsQueue(ProcessorName, p.redisPrefix)
}

// getProcessReprocessForwardsQueue returns the prefixed reprocess forwards queue name.
func (p *Processor) getProcessReprocessForwardsQueue() string {
	return tracker.PrefixedProcessReprocessForwardsQueue(ProcessorName, p.redisPrefix)
}

// getProcessReprocessBackwardsQueue returns the prefixed reprocess backwards queue name.
func (p *Processor) getProcessReprocessBackwardsQueue() string {
	return tracker.PrefixedProcessReprocessBackwardsQueue(ProcessorName, p.redisPrefix)
}

// flushRows is the flush function for the row buffer.
func (p *Processor) flushRows(ctx context.Context, rows []insertRow) error {
	if len(rows) == 0 {
		return nil
	}

	// Add timeout for ClickHouse operation
	insertCtx, cancel := context.WithTimeout(ctx, tracker.DefaultClickHouseTimeout)
	defer cancel()

	cols := NewColumns()

	for _, row := range rows {
		cols.Append(
			row.UpdatedAt,
			row.BlockNumber,
			row.TxHash,
			row.TxIndex,
			row.Frame.CallFrameID,
			row.Frame.ParentCallFrameID,
			row.Frame.CallFramePath,
			row.Frame.Depth,
			row.Frame.TargetAddress,
			row.Frame.CallType,
			row.Frame.Operation,
			row.Frame.OpcodeCount,
			row.Frame.ErrorCount,
			row.Frame.Gas,
			row.Frame.GasCumulative,
			row.Frame.MinDepth,
			row.Frame.MaxDepth,
			row.Frame.GasRefund,
			row.Frame.IntrinsicGas,
			row.Frame.StateGas,
			row.Frame.MemWordsSumBefore,
			row.Frame.MemWordsSumAfter,
			row.Frame.MemWordsSqSumBefore,
			row.Frame.MemWordsSqSumAfter,
			row.Frame.MemExpansionGas,
			row.Frame.ColdAccessCount,
			row.Frame.Precompile,
			row.Network,
		)
	}

	input := cols.Input()

	if err := p.clickhouse.Do(insertCtx, ch.Query{
		Body:  input.Into(p.config.Table),
		Input: input,
	}); err != nil {
		common.ClickHouseInsertsRows.WithLabelValues(
			p.network.Name, ProcessorName, p.config.Table, "failed", "",
		).Add(float64(len(rows)))

		return fmt.Errorf("failed to insert call frames: %w", err)
	}

	common.ClickHouseInsertsRows.WithLabelValues(
		p.network.Name, ProcessorName, p.config.Table, "success", "",
	).Add(float64(len(rows)))

	return nil
}

// insertCallFrames submits call frames to the row buffer for batched insertion.
func (p *Processor) insertCallFrames(ctx context.Context, frames []CallFrameRow, blockNumber uint64, txHash string, txIndex uint32, now time.Time) error {
	if len(frames) == 0 {
		return nil
	}

	// Convert to insertRow slice
	rows := make([]insertRow, len(frames))
	for i, frame := range frames {
		rows[i] = insertRow{
			Frame:       frame,
			BlockNumber: blockNumber,
			TxHash:      txHash,
			TxIndex:     txIndex,
			UpdatedAt:   now,
			Network:     p.network.Name,
		}
	}

	return p.rowBuffer.Submit(ctx, rows)
}

// startMetricsWorker starts the background metrics update worker.
func (p *Processor) startMetricsWorker() {
	p.metricsStartedMu.Lock()
	defer p.metricsStartedMu.Unlock()

	if p.metricsStarted {
		return
	}

	p.metricsStarted = true
	p.metricsStop = make(chan struct{})
	p.metricsWg.Add(1)

	go p.runMetricsWorker()
}

// stopMetricsWorker stops the background metrics update worker.
func (p *Processor) stopMetricsWorker() {
	p.metricsStartedMu.Lock()
	defer p.metricsStartedMu.Unlock()

	if !p.metricsStarted {
		return
	}

	close(p.metricsStop)
	p.metricsWg.Wait()
	p.metricsStarted = false
}

// runMetricsWorker runs the background metrics update loop.
func (p *Processor) runMetricsWorker() {
	defer p.metricsWg.Done()

	ticker := time.NewTicker(metricsUpdateInterval)
	defer ticker.Stop()

	// Do initial update
	p.updateMetricsBackground()

	for {
		select {
		case <-p.metricsStop:
			return
		case <-ticker.C:
			p.updateMetricsBackground()
		}
	}
}

// updateMetricsBackground updates expensive metrics in the background.
func (p *Processor) updateMetricsBackground() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Update blocks stored min/max
	minBlock, maxBlock, err := p.stateManager.GetMinMaxStoredBlocks(ctx, p.network.Name, ProcessorName)
	if err != nil {
		p.log.WithError(err).WithField("network", p.network.Name).Debug("failed to get min/max stored blocks")
	} else if minBlock != nil && maxBlock != nil {
		common.BlocksStored.WithLabelValues(p.network.Name, ProcessorName, "min").Set(float64(minBlock.Int64()))
		common.BlocksStored.WithLabelValues(p.network.Name, ProcessorName, "max").Set(float64(maxBlock.Int64()))
	}

	// Update head distance metric
	node := p.pool.GetHealthyExecutionNode()

	if node != nil {
		if latestBlockNum, err := node.BlockNumber(ctx); err == nil && latestBlockNum != nil {
			executionHead := new(big.Int).SetUint64(*latestBlockNum)

			distance, headType, err := p.stateManager.GetHeadDistance(ctx, ProcessorName, p.network.Name, p.processingMode, executionHead)
			if err != nil {
				p.log.WithError(err).Debug("Failed to calculate head distance in background metrics")
				common.HeadDistance.WithLabelValues(p.network.Name, ProcessorName, "error").Set(-1)
			} else {
				common.HeadDistance.WithLabelValues(p.network.Name, ProcessorName, headType).Set(float64(distance))
			}
		}
	}
}
