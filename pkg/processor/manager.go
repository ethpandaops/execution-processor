// Package processor coordinates block processing across multiple processor types.
//
// # Architecture Overview
//
// The Manager is the central coordinator that:
//   - Discovers new blocks from execution nodes
//   - Dispatches processing tasks to registered processors
//   - Manages distributed task queues via Redis/Asynq
//   - Implements leader election for multi-instance deployments
//   - Provides backpressure control via queue monitoring
//
// # Processing Flow
//
//  1. Manager.Start() initializes processors and, on the leader, starts one discovery loop per processor
//  2. Each loop calls its processor's ProcessNextBlock(), which discovers and enqueues tasks
//  3. Asynq workers (potentially distributed) process the tasks
//  4. Completion tracking marks blocks done when all tasks finish
//
// Processors never wait on each other: a long enqueue batch in one only delays that processor.
//
// # Leader Election
//
// When multiple instances run, only the leader performs block discovery.
// All instances can process tasks as Asynq workers.
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/ethpandaops/execution-processor/pkg/common"
	"github.com/ethpandaops/execution-processor/pkg/ethereum"
	"github.com/ethpandaops/execution-processor/pkg/leaderelection"
	"github.com/ethpandaops/execution-processor/pkg/processor/cryo"
	"github.com/ethpandaops/execution-processor/pkg/processor/tracker"
	transaction_simple "github.com/ethpandaops/execution-processor/pkg/processor/transaction/simple"
	transaction_structlog "github.com/ethpandaops/execution-processor/pkg/processor/transaction/structlog"
	transaction_structlog_agg "github.com/ethpandaops/execution-processor/pkg/processor/transaction/structlog_agg"
	redisconn "github.com/ethpandaops/execution-processor/pkg/redis"
	s "github.com/ethpandaops/execution-processor/pkg/state"
	"github.com/hibiken/asynq"
	r "github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
)

// retryDelayFunc returns an exponential backoff delay capped at 10 minutes.
// Delays: 5s, 10s, 20s, 40s, 80s, 160s, 320s, 600s (max).
func retryDelayFunc(n int, _ error, _ *asynq.Task) time.Duration {
	delay := time.Duration(5<<n) * time.Second // 5s * 2^n

	maxDelay := 10 * time.Minute
	if delay > maxDelay {
		return maxDelay
	}

	return delay
}

// archiveErrorHandler reports a task's final failure, naming its block and transaction, as asynq archives it.
func archiveErrorHandler(log logrus.FieldLogger) asynq.ErrorHandler {
	return asynq.ErrorHandlerFunc(func(ctx context.Context, task *asynq.Task, err error) {
		retried, _ := asynq.GetRetryCount(ctx)

		maxRetry, ok := asynq.GetMaxRetry(ctx)
		if !ok || retried < maxRetry {
			return
		}

		queue, _ := asynq.GetQueueName(ctx)
		taskID, _ := asynq.GetTaskID(ctx)

		//nolint:tagliatelle // task payloads use snake_case
		var payload struct {
			BlockNumber     json.Number `json:"block_number"`
			TransactionHash string      `json:"transaction_hash"`
		}

		_ = json.Unmarshal(task.Payload(), &payload)

		common.TasksArchived.WithLabelValues(queue, task.Type()).Inc()

		log.WithError(err).WithFields(logrus.Fields{
			"task_id":          taskID,
			"task_type":        task.Type(),
			"queue":            queue,
			"block_number":     payload.BlockNumber.String(),
			"transaction_hash": payload.TransactionHash,
			"retried":          retried,
		}).Error("Task archived after exhausting its retries")
	})
}

// Manager coordinates multiple processors with distributed task processing.
//
// It manages the complete lifecycle:
//   - Processor initialization and startup
//   - Block discovery loop (when leader)
//   - Asynq server for task processing (always)
//   - Queue monitoring and backpressure
//   - Graceful shutdown with goroutine cleanup
type Manager struct {
	log        logrus.FieldLogger
	config     *Config
	pool       *ethereum.Pool
	state      *s.Manager
	processors map[string]tracker.BlockProcessor

	// Redis/Asynq for distributed processing
	redisClient    *r.Client
	redisPrefix    string
	asynqClient    *asynq.Client
	asynqServer    *asynq.Server
	asynqInspector *asynq.Inspector

	network *ethereum.Network

	// Leader election
	leaderElector leaderelection.Elector
	isLeader      bool

	stopChan         chan struct{}
	blockProcessStop chan struct{}

	// Synchronization for goroutine management
	blockProcessMutex sync.RWMutex
	monitorMutex      sync.Mutex
	isMonitoring      bool
	monitorCancel     context.CancelFunc
	stopped           bool
	stopMutex         sync.Mutex

	// WaitGroup for tracking all goroutines
	wg sync.WaitGroup

	// Track queue high water marks
	queueHighWaterMarks map[string]int
	queueMetricsMutex   sync.RWMutex
}

func NewManager(log logrus.FieldLogger, config *Config, pool *ethereum.Pool, state *s.Manager, redis *r.Client, redisPrefix string) (*Manager, error) {
	// Create separate Redis clients for Asynq to avoid shutdown issues
	asynqRedisOpt := redisconn.ConnOpt(redis)

	// Initialize Asynq client with its own Redis connection
	asynqClient := asynq.NewClient(asynqRedisOpt)

	// Initialize Asynq inspector for task management (deletion before reprocessing)
	asynqInspector := asynq.NewInspector(asynqRedisOpt)

	// Queues are registered once the processors are initialized.
	asynqServer := newAsynqServer(asynqRedisOpt, config.Concurrency, map[string]int{}, log)

	return &Manager{
		log:                 log.WithField("component", "processor"),
		config:              config,
		pool:                pool,
		state:               state,
		processors:          make(map[string]tracker.BlockProcessor),
		redisClient:         redis,
		redisPrefix:         redisPrefix,
		asynqClient:         asynqClient,
		asynqServer:         asynqServer,
		asynqInspector:      asynqInspector,
		stopChan:            make(chan struct{}),
		blockProcessStop:    make(chan struct{}),
		queueHighWaterMarks: make(map[string]int),
	}, nil
}

func (m *Manager) Start(ctx context.Context) error {
	m.log.Info("Starting processor manager")

	// Start state manager (idempotent - safe to call even if already started by server.go).
	// This ensures ClickHouse connections are established for embedded mode where
	// the processor is started directly without the server wrapper.
	if err := m.state.Start(ctx); err != nil {
		return fmt.Errorf("failed to start state manager: %w", err)
	}

	// wait for execution node to be healthy
	node, err := m.pool.WaitForHealthyExecutionNode(ctx)
	if err != nil {
		return fmt.Errorf("failed to wait for healthy execution node: %w", err)
	}

	if node == nil {
		return fmt.Errorf("no healthy execution node available")
	}

	m.network, err = m.pool.GetNetworkByChainID(node.ChainID())
	if err != nil {
		return fmt.Errorf("failed to get network by chain ID: %w", err)
	}

	// Set network on state manager for metrics
	m.state.SetNetwork(m.network.Name)

	// Initialize processors
	if initErr := m.initializeProcessors(ctx); initErr != nil {
		return fmt.Errorf("failed to initialize processors: %w", initErr)
	}

	for _, name := range m.state.LimiterExclusions() {
		if _, ok := m.processors[name]; !ok {
			m.log.WithField("processor", name).Warn("Limiter excludes a processor that is not running, so it changes nothing")
		}
	}

	// Update asynq server with processor queues
	if updateErr := m.updateAsynqQueues(); updateErr != nil {
		return fmt.Errorf("failed to update asynq queues: %w", updateErr)
	}

	// Initialize leader election if enabled
	if m.config.LeaderElection.Enabled {
		leaderKey := fmt.Sprintf("leader:%s:%s", m.network.Name, m.config.Mode)
		if m.redisPrefix != "" {
			leaderKey = fmt.Sprintf("%s:%s", m.redisPrefix, leaderKey)
		}

		leaderConfig := &leaderelection.Config{
			TTL:             m.config.LeaderElection.TTL,
			RenewalInterval: m.config.LeaderElection.RenewalInterval,
			NodeID:          m.config.LeaderElection.NodeID,
		}

		m.log.WithFields(logrus.Fields{
			"leader_key":       leaderKey,
			"ttl":              leaderConfig.TTL,
			"renewal_interval": leaderConfig.RenewalInterval,
			"network":          m.network.Name,
			"mode":             m.config.Mode,
		}).Debug("Creating leader elector")

		m.leaderElector, err = leaderelection.NewRedisElector(
			m.redisClient,
			m.log,
			leaderKey,
			leaderConfig,
		)
		if err != nil {
			return fmt.Errorf("failed to create leader elector: %w", err)
		}

		// Register callback for guaranteed leadership notification
		m.leaderElector.OnLeadershipChange(func(ctx context.Context, isLeader bool) {
			if isLeader {
				m.handleLeadershipGain(ctx)
			} else {
				m.handleLeadershipLoss()
			}
		})

		// Start leader election
		if err := m.leaderElector.Start(ctx); err != nil {
			return fmt.Errorf("failed to start leader election: %w", err)
		}

		m.log.Debug("Leader election started with callback-based notification")
	} else {
		// If leader election is disabled, always act as leader
		m.blockProcessMutex.Lock()
		m.isLeader = true
		stop := m.blockProcessStop
		m.blockProcessMutex.Unlock()

		m.wg.Add(1)

		go func() {
			defer m.wg.Done()

			m.runBlockProcessing(ctx, stop)
		}()

		m.log.Info("Leader election disabled - running as standalone processor")
	}

	// Start Asynq server (worker) - always runs regardless of leadership
	if m.asynqServer != nil {
		mux, err := m.setupWorkerHandlers()
		if err != nil {
			return fmt.Errorf("failed to setup worker handlers: %w", err)
		}

		m.wg.Add(1)

		go func() {
			defer m.wg.Done()

			if err := m.asynqServer.Start(mux); err != nil {
				m.log.WithError(err).Error("Asynq server failed")
			}
		}()

		m.log.Info("Worker started for distributed task processing")
	}

	// Initialize blocks stored metrics immediately for visibility
	m.initializeBlocksStoredMetrics(ctx)

	// Start periodic blocks stored metrics updater
	m.wg.Add(1)

	metricsUpdater := func() {
		defer m.wg.Done()

		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.updateBlocksStoredMetrics(ctx)
			}
		}
	}
	go metricsUpdater()

	m.log.Info("Started periodic blocks stored metrics updater")

	// Wait for stop signal
	<-m.stopChan

	m.log.Info("Stop signal received")

	return nil
}

func (m *Manager) Stop(ctx context.Context) error {
	m.stopMutex.Lock()

	if m.stopped {
		m.stopMutex.Unlock()

		return nil // Already stopped
	}

	m.stopped = true
	m.stopMutex.Unlock()

	m.log.Info("Stopping processor manager")
	close(m.stopChan)

	// Stop queue monitoring
	m.stopQueueMonitoring()

	// Stop block processing if running
	m.blockProcessMutex.Lock()

	if m.isLeader && m.blockProcessStop != nil {
		select {
		case <-m.blockProcessStop:
			// Already closed
		default:
			close(m.blockProcessStop)
		}

		m.blockProcessStop = nil
	}

	m.blockProcessMutex.Unlock()

	// Stop Asynq server first (before stopping Redis-dependent services)
	if m.asynqServer != nil {
		m.asynqServer.Stop()
		m.asynqServer.Shutdown() // Wait for graceful shutdown
		m.log.Info("Asynq server stopped")
	}

	// Stop leader election
	if m.leaderElector != nil {
		// Create a timeout context for leader election stop
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := m.leaderElector.Stop(stopCtx); err != nil {
			m.log.WithError(err).Error("Failed to stop leader election")
		}
	}

	// Stop all processors
	for name, processor := range m.processors {
		if err := processor.Stop(ctx); err != nil {
			m.log.WithError(err).WithField("processor", name).Error("Failed to stop processor")
		}
	}

	// Close Asynq client
	if m.asynqClient != nil {
		if err := m.asynqClient.Close(); err != nil {
			m.log.WithError(err).Error("Failed to close Asynq client")
		}
	}

	// Close Asynq inspector
	if m.asynqInspector != nil {
		if err := m.asynqInspector.Close(); err != nil {
			m.log.WithError(err).Error("Failed to close Asynq inspector")
		}
	}

	// Wait for all goroutines to complete
	m.wg.Wait()
	m.log.Info("All goroutines stopped")

	return nil
}

func (m *Manager) initializeProcessors(ctx context.Context) error {
	m.log.Debug("Initializing processors")

	// Initialize transaction structlog processor if enabled
	if m.config.TransactionStructlog.Enabled {
		m.log.Debug("Transaction structlog processor is enabled, initializing...")

		processor, err := transaction_structlog.New(&transaction_structlog.Dependencies{
			Log:            m.log.WithField("processor", "transaction_structlog"),
			Pool:           m.pool,
			State:          m.state,
			AsynqClient:    m.asynqClient,
			AsynqInspector: m.asynqInspector,
			RedisClient:    m.redisClient,
			Network:        m.network,
			RedisPrefix:    m.redisPrefix,
			StaleThreshold: m.config.StaleBlockDetection.StaleThreshold,
		}, &m.config.TransactionStructlog)
		if err != nil {
			return fmt.Errorf("failed to create transaction_structlog processor: %w", err)
		}

		m.processors["transaction_structlog"] = processor

		// Set processing mode from config
		processor.SetProcessingMode(m.config.Mode)

		m.log.WithField("processor", "transaction_structlog").Info("Initialized processor")

		if err := m.startProcessorWithRetry(ctx, processor, "transaction_structlog"); err != nil {
			return fmt.Errorf("failed to start transaction_structlog processor: %w", err)
		}
	} else {
		m.log.Debug("Transaction structlog processor is disabled")
	}

	// Initialize transaction simple processor if enabled
	if m.config.TransactionSimple.Enabled {
		m.log.Debug("Transaction simple processor is enabled, initializing...")

		processor, err := transaction_simple.New(&transaction_simple.Dependencies{
			Log:            m.log.WithField("processor", "transaction_simple"),
			Pool:           m.pool,
			State:          m.state,
			AsynqClient:    m.asynqClient,
			AsynqInspector: m.asynqInspector,
			RedisClient:    m.redisClient,
			Network:        m.network,
			RedisPrefix:    m.redisPrefix,
			StaleThreshold: m.config.StaleBlockDetection.StaleThreshold,
		}, &m.config.TransactionSimple)
		if err != nil {
			return fmt.Errorf("failed to create transaction_simple processor: %w", err)
		}

		m.processors["transaction_simple"] = processor

		// Set processing mode from config
		processor.SetProcessingMode(m.config.Mode)

		m.log.WithField("processor", "transaction_simple").Info("Initialized processor")

		if err := m.startProcessorWithRetry(ctx, processor, "transaction_simple"); err != nil {
			return fmt.Errorf("failed to start transaction_simple processor: %w", err)
		}
	} else {
		m.log.Debug("Transaction simple processor is disabled")
	}

	// Initialize transaction structlog_agg processor if enabled
	if m.config.TransactionStructlogAgg.Enabled {
		m.log.Debug("Transaction structlog_agg processor is enabled, initializing...")

		processor, err := transaction_structlog_agg.New(&transaction_structlog_agg.Dependencies{
			Log:            m.log.WithField("processor", "transaction_structlog_agg"),
			Pool:           m.pool,
			State:          m.state,
			AsynqClient:    m.asynqClient,
			AsynqInspector: m.asynqInspector,
			RedisClient:    m.redisClient,
			Network:        m.network,
			RedisPrefix:    m.redisPrefix,
			StaleThreshold: m.config.StaleBlockDetection.StaleThreshold,
		}, &m.config.TransactionStructlogAgg)
		if err != nil {
			return fmt.Errorf("failed to create transaction_structlog_agg processor: %w", err)
		}

		m.processors["transaction_structlog_agg"] = processor

		// Set processing mode from config
		processor.SetProcessingMode(m.config.Mode)

		m.log.WithField("processor", "transaction_structlog_agg").Info("Initialized processor")

		if err := m.startProcessorWithRetry(ctx, processor, "transaction_structlog_agg"); err != nil {
			return fmt.Errorf("failed to start transaction_structlog_agg processor: %w", err)
		}
	} else {
		m.log.Debug("Transaction structlog_agg processor is disabled")
	}

	if err := m.initializeCryoProcessors(ctx); err != nil {
		return err
	}

	m.log.WithField("total_processors", len(m.processors)).Info("Completed processor initialization")

	return nil
}

// initializeCryoProcessors creates one processor per enabled cryo group. Unlike
// the other processors this is one config to many processors, because a group
// is one cryo invocation and therefore one unit of progress.
func (m *Manager) initializeCryoProcessors(ctx context.Context) error {
	if !m.config.Cryo.Enabled {
		m.log.Debug("Cryo processors are disabled")

		return nil
	}

	for i := range m.config.Cryo.Groups {
		groupCfg := &m.config.Cryo.Groups[i]

		if !groupCfg.Enabled {
			continue
		}

		processor, err := cryo.New(&cryo.Dependencies{
			Log:            m.log,
			Pool:           m.pool,
			State:          m.state,
			AsynqClient:    m.asynqClient,
			AsynqInspector: m.asynqInspector,
			RedisClient:    m.redisClient,
			Network:        m.network,
			RedisPrefix:    m.redisPrefix,
			StaleThreshold: m.config.StaleBlockDetection.StaleThreshold,
		}, &m.config.Cryo, groupCfg)
		if err != nil {
			return fmt.Errorf("failed to create cryo processor for group %s: %w", groupCfg.Name, err)
		}

		name := processor.Name()
		m.processors[name] = processor

		processor.SetProcessingMode(m.config.Mode)

		m.log.WithField("processor", name).Info("Initialized processor")

		if err := m.startProcessorWithRetry(ctx, processor, name); err != nil {
			return fmt.Errorf("failed to start %s processor: %w", name, err)
		}
	}

	return nil
}

// startProcessorWithRetry starts a processor with infinite retry and capped exponential backoff.
// This ensures processors can wait for their dependencies (like ClickHouse) to become available.
func (m *Manager) startProcessorWithRetry(ctx context.Context, processor tracker.BlockProcessor, name string) error {
	const (
		baseDelay = 100 * time.Millisecond
		maxDelay  = 10 * time.Second
	)

	attempt := 0

	for {
		err := processor.Start(ctx)
		if err == nil {
			if attempt > 0 {
				m.log.WithField("processor", name).Info("Processor started successfully after retries")
			}

			return nil
		}

		// Calculate delay with exponential backoff, capped at maxDelay
		delay := baseDelay * time.Duration(1<<attempt)
		if delay > maxDelay {
			delay = maxDelay
		}

		m.log.WithFields(logrus.Fields{
			"processor": name,
			"attempt":   attempt + 1,
			"delay":     delay,
			"error":     err,
		}).Warn("Failed to start processor, retrying...")

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}

		attempt++
	}
}

// processNextBlock runs one ProcessNextBlock for a processor and reports whether it did work.
func (m *Manager) processNextBlock(ctx context.Context, name string, processor tracker.BlockProcessor) bool {
	if skip, reason := m.shouldSkipBlockProcessing(ctx, name); skip {
		m.log.WithFields(logrus.Fields{
			"processor":      name,
			"reason":         reason,
			"max_queue_size": m.config.MaxProcessQueueSize,
		}).Warn("Skipping block processing due to queue backpressure")

		return false
	}

	workDone := false
	startTime := time.Now()

	if err := processor.ProcessNextBlock(ctx); err != nil {
		if errors.Is(err, s.ErrNoMoreBlocks) {
			m.log.WithField("processor", name).Debug("No more blocks to process")

			return false
		}

		if isWaitingForBlockError(err) {
			m.log.WithError(err).WithField("processor", name).Debug("Processor waiting for new block")
		} else {
			m.log.WithError(err).WithField("processor", name).Error("Failed to process block")
		}

		common.ProcessorErrors.WithLabelValues(m.network.Name, name, "process_block", "processing").Inc()
	} else {
		workDone = true
		duration := time.Since(startTime)

		common.BlockProcessingDuration.WithLabelValues(m.network.Name, name).Observe(duration.Seconds())

		m.log.WithFields(logrus.Fields{
			"processor": name,
			"duration":  duration,
		}).Debug("Successfully processed block")
	}

	return workDone
}

// updateHeadDistanceMetrics refreshes every processor's head distance against the execution node head.
func (m *Manager) updateHeadDistanceMetrics(ctx context.Context) {
	var executionHead *big.Int

	if node := m.pool.GetHealthyExecutionNode(); node != nil {
		if latestBlockNum, err := node.BlockNumber(ctx); err == nil && latestBlockNum != nil {
			executionHead = new(big.Int).SetUint64(*latestBlockNum)
		}
	}

	for name := range m.processors {
		m.updateHeadDistanceMetric(ctx, name, executionHead)
	}
}

// updateHeadDistanceMetric calculates and updates the head distance metric for a processor.
func (m *Manager) updateHeadDistanceMetric(ctx context.Context, processorName string, executionHead *big.Int) {
	distance, headType, err := m.state.GetHeadDistance(ctx, processorName, m.network.Name, m.config.Mode, executionHead)
	if err != nil {
		m.log.WithError(err).WithFields(logrus.Fields{
			"processor": processorName,
			"network":   m.network.Name,
		}).Debug("Failed to calculate head distance")

		// Set metric to -1 to indicate calculation error
		common.HeadDistance.WithLabelValues(m.network.Name, processorName, "error").Set(-1)

		return
	}

	// Update the metric
	common.HeadDistance.WithLabelValues(m.network.Name, processorName, headType).Set(float64(distance))

	m.log.WithFields(logrus.Fields{
		"processor": processorName,
		"network":   m.network.Name,
		"distance":  distance,
		"head_type": headType,
	}).Debug("Updated head distance metric")
}

func (m *Manager) setupWorkerHandlers() (*asynq.ServeMux, error) {
	mux := asynq.NewServeMux()

	// Register handlers from all processors
	for name, processor := range m.processors {
		handlers := processor.GetHandlers()
		for taskType, handler := range handlers {
			mux.HandleFunc(taskType, handler)
			m.log.WithFields(logrus.Fields{
				"processor": name,
				"task_type": taskType,
			}).Info("Registered task handler")
		}
	}

	return mux, nil
}

func (m *Manager) handleLeadershipGain(ctx context.Context) {
	m.blockProcessMutex.Lock()
	defer m.blockProcessMutex.Unlock()

	select {
	case <-m.stopChan:
		m.log.Info("Gained leadership while stopping - not starting block processing")

		return
	default:
	}

	m.isLeader = true
	m.log.Info("Gained leadership - starting block processing")

	// Reset the stop channel for block processing
	stop := make(chan struct{})
	m.blockProcessStop = stop

	// Log network info
	if m.network != nil {
		m.log.WithFields(logrus.Fields{
			"network": m.network.Name,
		}).Debug("Starting block processing for network")
	}

	// Start block processing loop
	m.log.Debug("Starting runBlockProcessing goroutine")

	m.wg.Add(1)

	go func() {
		defer m.wg.Done()

		m.log.Debug("runBlockProcessing goroutine started")
		m.runBlockProcessing(ctx, stop)
	}()
}

func (m *Manager) handleLeadershipLoss() {
	m.blockProcessMutex.Lock()
	defer m.blockProcessMutex.Unlock()

	m.isLeader = false
	m.log.Info("Lost leadership - stopping block processing")

	// Stop queue monitoring first
	m.stopQueueMonitoring()

	// Stop block processing
	if m.blockProcessStop != nil {
		select {
		case <-m.blockProcessStop:
			// Already closed
		default:
			close(m.blockProcessStop)
		}

		m.blockProcessStop = nil
	}
}

// headDistanceInterval is how often the leader refreshes the head distance metrics.
const headDistanceInterval = 15 * time.Second

// runBlockProcessing runs one discovery loop per processor plus the leader's metrics until stop or ctx ends.
func (m *Manager) runBlockProcessing(ctx context.Context, stop <-chan struct{}) {
	defer func() {
		if recovered := recover(); recovered != nil {
			m.log.WithField("panic", recovered).Error("Block processing panic recovered")
		}

		m.log.Debug("Block processing goroutine exiting")
	}()

	select {
	case <-ctx.Done():
		m.log.Warn("Context already cancelled when entering runBlockProcessing")

		return
	default:
	}

	m.log.WithFields(logrus.Fields{
		"interval":             m.config.Interval,
		"processors":           len(m.processors),
		"stale_check_interval": m.config.StaleBlockDetection.CheckInterval,
		"stale_threshold":      m.config.StaleBlockDetection.StaleThreshold,
		"gap_scan_interval":    m.config.GapDetection.ScanInterval,
		"gap_detection":        m.config.GapDetection.Enabled,
	}).Info("Started block processing loop")

	if len(m.processors) == 0 {
		m.log.Error("No processors available! Cannot process blocks")

		return
	}

	var loops sync.WaitGroup

	for name, processor := range m.processors {
		loops.Add(1)

		go func() {
			defer loops.Done()

			m.runProcessorLoop(ctx, stop, name, processor)
		}()
	}

	m.startQueueMonitoring(ctx)

	queueMonitorTicker := time.NewTicker(30 * time.Second)
	headDistanceTicker := time.NewTicker(headDistanceInterval)

	func() {
		defer queueMonitorTicker.Stop()
		defer headDistanceTicker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				m.log.Info("Block processing stopped")

				return
			case <-queueMonitorTicker.C:
				m.startQueueMonitoring(ctx)
			case <-headDistanceTicker.C:
				m.updateHeadDistanceMetrics(ctx)
			}
		}
	}()

	loops.Wait()
}

// runProcessorLoop enqueues one processor's blocks, running its stale and gap checks between its own batches.
func (m *Manager) runProcessorLoop(ctx context.Context, stop <-chan struct{}, name string, processor tracker.BlockProcessor) {
	defer func() {
		if recovered := recover(); recovered != nil {
			m.log.WithFields(logrus.Fields{"processor": name, "panic": recovered}).Error("Processor loop panic recovered")
		}
	}()

	staleBlockTicker := time.NewTicker(m.config.StaleBlockDetection.CheckInterval)
	defer staleBlockTicker.Stop()

	gapScanTicker := time.NewTicker(m.config.GapDetection.ScanInterval)
	defer gapScanTicker.Stop()

	var backoff time.Duration

	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-staleBlockTicker.C:
			m.checkStaleBlocks(ctx, name, processor)

			continue
		case <-gapScanTicker.C:
			m.checkGaps(ctx, name, processor)

			continue
		default:
		}

		if !m.leading() {
			m.log.WithField("processor", name).Warn("No longer leader but block processing still running - stopping")

			return
		}

		workDone := m.processNextBlock(ctx, name, processor)

		var wait time.Duration

		switch {
		case m.config.Interval > 0:
			wait = m.config.Interval
			backoff = 0
		case !workDone:
			backoff = m.calculateBackpressureBackoff(backoff)
			wait = backoff
		default:
			backoff = 0

			continue
		}

		timer := time.NewTimer(wait)

		select {
		case <-ctx.Done():
			timer.Stop()

			return
		case <-stop:
			timer.Stop()

			return
		case <-timer.C:
		}
	}
}

// leading reports whether this instance currently holds leadership.
func (m *Manager) leading() bool {
	m.blockProcessMutex.RLock()
	defer m.blockProcessMutex.RUnlock()

	return m.isLeader
}

// calculateBackpressureBackoff calculates the next backoff duration using exponential backoff with jitter.
func (m *Manager) calculateBackpressureBackoff(current time.Duration) time.Duration {
	var next time.Duration

	if current == 0 {
		// Start with minimum backoff
		next = DefaultBackpressureBackoffMin
	} else {
		// Double the current backoff (exponential)
		next = current * 2
	}

	// Cap at maximum backoff
	if next > DefaultBackpressureBackoffMax {
		next = DefaultBackpressureBackoffMax
	}

	// Add jitter (up to 25% of the backoff duration)
	//nolint:gosec // G404: Weak RNG is fine for backoff jitter - no security requirement
	jitter := time.Duration(rand.Float64() * DefaultBackpressureJitterFraction * float64(next))
	next += jitter

	m.log.WithFields(logrus.Fields{
		"previous_backoff": current,
		"next_backoff":     next,
		"jitter":           jitter,
	}).Debug("Calculated backpressure backoff")

	return next
}

// monitorQueues monitors queue health and archived items.
func (m *Manager) monitorQueues(ctx context.Context) {
	// Monitor each processor's queues
	for name, processor := range m.processors {
		// Check for context cancellation between processors
		select {
		case <-ctx.Done():
			m.log.Debug("Context cancelled during queue monitoring")

			return
		default:
		}

		queues := processor.GetQueues()
		for _, queue := range queues {
			// Check for context cancellation between queues
			select {
			case <-ctx.Done():
				m.log.Debug("Context cancelled during queue monitoring")

				return
			default:
			}

			// Only monitor queues that match the current processing mode or reprocess queue
			shouldMonitor := false

			// Always monitor the reprocess queue (high priority for orphaned/stale blocks)
			if strings.Contains(queue.Name, "reprocess") {
				shouldMonitor = true
			} else {
				switch m.config.Mode {
				case tracker.FORWARDS_MODE:
					shouldMonitor = strings.Contains(queue.Name, "forwards")
				case tracker.BACKWARDS_MODE:
					shouldMonitor = strings.Contains(queue.Name, "backwards")
				}
			}

			if !shouldMonitor {
				m.log.WithFields(logrus.Fields{
					"queue": queue.Name,
					"mode":  m.config.Mode,
				}).Debug("Skipped queue monitoring - does not match processing mode")

				continue
			}

			// Queue name is already prefixed from GetQueues()
			info, err := m.asynqInspector.GetQueueInfo(queue.Name)
			if err != nil {
				// Queue doesn't exist yet (no tasks enqueued) - this is normal for reprocess queue
				if isQueueNotFound(err) {
					m.log.WithFields(logrus.Fields{
						"processor": name,
						"queue":     queue.Name,
					}).Debug("Queue does not exist yet, skipping monitoring")

					continue
				}

				m.log.WithError(err).WithFields(logrus.Fields{
					"processor": name,
					"queue":     queue.Name,
				}).Warn("Failed to get queue info")

				common.ProcessorErrors.WithLabelValues(m.network.Name, name, "queue_monitor", "get_info").Inc()

				continue
			}

			// Update metrics
			common.QueueDepth.WithLabelValues(m.network.Name, name, queue.Name).Set(float64(info.Size))
			common.QueueArchivedItems.WithLabelValues(m.network.Name, name, queue.Name).Set(float64(info.Archived))

			// Track high water marks
			m.queueMetricsMutex.Lock()

			if info.Size > m.queueHighWaterMarks[queue.Name] {
				m.queueHighWaterMarks[queue.Name] = info.Size
				common.QueueHighWaterMark.WithLabelValues(
					m.network.Name, name, queue.Name,
				).Set(float64(info.Size))
			}

			m.queueMetricsMutex.Unlock()

			// Log warning if archived items exceed threshold
			if info.Archived > 100 {
				m.log.WithFields(logrus.Fields{
					"processor": name,
					"queue":     queue.Name,
					"archived":  info.Archived,
					"pending":   info.Pending,
					"active":    info.Active,
					"size":      info.Size,
				}).Warn("High number of archived items in queue")
			}
		}
	}
}

// startQueueMonitoring starts queue monitoring with proper goroutine lifecycle management.
func (m *Manager) startQueueMonitoring(ctx context.Context) {
	m.monitorMutex.Lock()
	defer m.monitorMutex.Unlock()

	// If monitoring is already running, don't start another one
	if m.isMonitoring {
		m.log.Debug("Queue monitoring already running, skipping")

		return
	}

	// Create a new context for monitoring that can be cancelled
	monitorCtx, cancel := context.WithCancel(ctx)

	m.monitorCancel = cancel
	m.isMonitoring = true

	m.wg.Add(1)

	go func() {
		defer m.wg.Done()
		defer func() {
			// Recovery from panics to prevent goroutine leaks
			if recovered := recover(); recovered != nil {
				m.log.WithField("panic", recovered).Error("Queue monitoring panic recovered")
			}

			// Clean up monitoring state
			m.monitorMutex.Lock()
			m.isMonitoring = false
			m.monitorCancel = nil
			m.monitorMutex.Unlock()
		}()

		m.monitorQueues(monitorCtx)
	}()
}

// stopQueueMonitoring stops the queue monitoring goroutine.
func (m *Manager) stopQueueMonitoring() {
	m.monitorMutex.Lock()
	defer m.monitorMutex.Unlock()

	if m.monitorCancel != nil {
		m.monitorCancel()
		m.monitorCancel = nil
	}

	m.isMonitoring = false
}

// updateAsynqQueues updates the asynq server with processor queues.
func (m *Manager) updateAsynqQueues() error {
	// Collect all queues from processors
	queues := make(map[string]int)

	for _, processor := range m.processors {
		for _, queue := range processor.GetQueues() {
			// Register queues that match the current processing mode or the reprocess queue
			shouldInclude := false

			// Always include the reprocess queue (high priority for orphaned/stale blocks)
			if strings.Contains(queue.Name, "reprocess") {
				shouldInclude = true
			} else {
				switch m.config.Mode {
				case tracker.FORWARDS_MODE:
					shouldInclude = strings.Contains(queue.Name, "forwards")
				case tracker.BACKWARDS_MODE:
					shouldInclude = strings.Contains(queue.Name, "backwards")
				}
			}

			if shouldInclude {
				// Queue names are already prefixed by GetQueues()
				queues[queue.Name] = queue.Priority
				m.log.WithFields(logrus.Fields{
					"queue":    queue.Name,
					"priority": queue.Priority,
					"mode":     m.config.Mode,
				}).Debug("Added queue to asynq server")
			} else {
				m.log.WithFields(logrus.Fields{
					"queue": queue.Name,
					"mode":  m.config.Mode,
				}).Debug("Skipped queue - does not match processing mode")
			}
		}
	}

	// Recreate asynq server with updated queues
	if m.asynqServer != nil {
		m.asynqServer.Stop()
	}

	m.asynqServer = newAsynqServer(redisconn.ConnOpt(m.redisClient), m.config.Concurrency, queues, m.log)

	return nil
}

// newAsynqServer creates the task worker; priorities are weights so equal-priority queues share free workers.
func newAsynqServer(opt asynq.RedisConnOpt, concurrency int, queues map[string]int, log logrus.FieldLogger) *asynq.Server {
	return asynq.NewServer(opt, asynq.Config{
		Concurrency:    concurrency,
		Queues:         queues,
		StrictPriority: false,
		LogLevel:       asynq.InfoLevel,
		Logger:         log,
		RetryDelayFunc: retryDelayFunc,
		ErrorHandler:   archiveErrorHandler(log),
	})
}

// isWaitingForBlockError checks if an error indicates we're waiting for a new block.
func isWaitingForBlockError(err error) bool {
	if err == nil {
		return false
	}

	errStr := strings.ToLower(err.Error())

	return strings.Contains(errStr, "not yet available") ||
		strings.Contains(errStr, "waiting for block") ||
		strings.Contains(errStr, "chain tip")
}

// shouldSkipBlockProcessing reports whether a processor's own queues are over the backpressure threshold.
func (m *Manager) shouldSkipBlockProcessing(ctx context.Context, name string) (bool, string) {
	select {
	case <-ctx.Done():
		return true, "context cancelled"
	default:
	}

	skipReasons := []string{}
	shouldSkip := false

	for _, queueName := range m.modeQueues(name) {
		info, err := m.asynqInspector.GetQueueInfo(queueName)
		if err != nil {
			// Queue doesn't exist yet (no tasks enqueued) - this is normal for reprocess queue
			if isQueueNotFound(err) {
				m.log.WithFields(logrus.Fields{
					"processor": name,
					"queue":     queueName,
				}).Debug("Queue does not exist yet, skipping backpressure check")

				continue
			}

			m.log.WithError(err).WithFields(logrus.Fields{
				"processor": name,
				"queue":     queueName,
			}).Warn("Failed to get queue info for backpressure check")

			continue
		}

		common.QueueDepth.WithLabelValues(m.network.Name, name, queueName).Set(float64(info.Size))

		if info.Size > m.config.MaxProcessQueueSize {
			shouldSkip = true

			skipReasons = append(skipReasons,
				fmt.Sprintf("%s: %d/%d", queueName, info.Size, m.config.MaxProcessQueueSize))

			common.QueueBackpressureActive.WithLabelValues(
				m.network.Name, name,
			).Set(1)

			m.log.WithFields(logrus.Fields{
				"processor":  name,
				"queue":      queueName,
				"queue_size": info.Size,
				"max_size":   m.config.MaxProcessQueueSize,
				"pending":    info.Pending,
				"active":     info.Active,
			}).Warn("Queue backpressure active - will skip block processing")
		} else if info.Size < int(float64(m.config.MaxProcessQueueSize)*m.config.BackpressureHysteresis) {
			common.QueueBackpressureActive.WithLabelValues(
				m.network.Name, name,
			).Set(0)
		}
	}

	if shouldSkip {
		common.BlockProcessingSkipped.WithLabelValues(
			m.network.Name, name, "queue_backpressure",
		).Inc()
	}

	return shouldSkip, strings.Join(skipReasons, ", ")
}

// isQueueNotFound reports whether a queue lookup failed because nothing was ever enqueued to the queue.
// GetQueueInfo doesn't wrap asynq.ErrQueueNotFound, so its message is all there is to go by.
func isQueueNotFound(err error) bool {
	return strings.Contains(err.Error(), "NOT_FOUND") || strings.Contains(err.Error(), "does not exist")
}

// modeQueues returns the named processor's process and reprocess queues for the current processing mode.
func (m *Manager) modeQueues(processorName string) []string {
	if m.config.Mode == tracker.BACKWARDS_MODE {
		return []string{
			tracker.PrefixedProcessBackwardsQueue(processorName, m.redisPrefix),
			tracker.PrefixedProcessReprocessBackwardsQueue(processorName, m.redisPrefix),
		}
	}

	return []string{
		tracker.PrefixedProcessForwardsQueue(processorName, m.redisPrefix),
		tracker.PrefixedProcessReprocessForwardsQueue(processorName, m.redisPrefix),
	}
}

// longestQueueWait returns how long the oldest waiting task in a processor's queues has been queued.
func (m *Manager) longestQueueWait(processorName string) (time.Duration, error) {
	var longest time.Duration

	for _, queueName := range m.modeQueues(processorName) {
		info, err := m.asynqInspector.GetQueueInfo(queueName)
		if err != nil && isQueueNotFound(err) {
			continue
		}

		if err != nil {
			return 0, fmt.Errorf("failed to get info of queue %s: %w", queueName, err)
		}

		longest = max(longest, info.Latency)
	}

	return longest, nil
}

// GetQueueName returns the named processor's process queue for the current processing mode.
func (m *Manager) GetQueueName(processorName string) string {
	if m.config.Mode == tracker.BACKWARDS_MODE {
		return tracker.PrefixedProcessBackwardsQueue(processorName, m.redisPrefix)
	}

	return tracker.PrefixedProcessForwardsQueue(processorName, m.redisPrefix)
}

// HasProcessor reports whether the named processor is enabled and initialized.
func (m *Manager) HasProcessor(name string) bool {
	_, exists := m.processors[name]

	return exists
}

// QueueBlockManually allows manual queuing of a specific block for processing.
func (m *Manager) QueueBlockManually(ctx context.Context, processorName string, blockNumber uint64) (*QueueResult, error) {
	// Validate processor exists
	processor, exists := m.processors[processorName]
	if !exists {
		return nil, fmt.Errorf("processor %s not found", processorName)
	}

	// Get a healthy execution node
	node, err := m.pool.WaitForHealthyExecutionNode(ctx)
	if err != nil {
		return nil, fmt.Errorf("no healthy execution nodes available: %w", err)
	}

	// Fetch block from execution node
	// Check for potential overflow - int64 max is 9223372036854775807
	const maxInt64 = 9223372036854775807
	if blockNumber > maxInt64 {
		return nil, fmt.Errorf("block number %d exceeds maximum int64 value", blockNumber)
	}

	block, err := node.BlockByNumber(ctx, big.NewInt(int64(blockNumber)))
	if err != nil {
		return nil, fmt.Errorf("failed to fetch block %d: %w", blockNumber, err)
	}

	// Every processor's own ProcessBlock records the ledger row, registers the
	// block for completion tracking and enqueues its work, so the manual path
	// produces exactly the state the automatic path does.
	if err := processor.ProcessBlock(ctx, block); err != nil {
		return nil, fmt.Errorf("failed to queue block %d for %s: %w", blockNumber, processorName, err)
	}

	return &QueueResult{
		TransactionCount: len(block.Transactions()),
	}, nil
}

// QueueResult contains the result of queuing a block.
type QueueResult struct {
	TransactionCount int
}

// initializeBlocksStoredMetrics sets initial values for blocks stored metrics to ensure visibility.
func (m *Manager) initializeBlocksStoredMetrics(ctx context.Context) {
	// Initialize metrics with 0 values for each processor to ensure they're visible in Prometheus
	for processorName := range m.processors {
		// Try to get actual values first
		minBlock, maxBlock, err := m.state.GetMinMaxStoredBlocks(ctx, m.network.Name, processorName)
		if err != nil {
			m.log.WithError(err).WithFields(logrus.Fields{
				"network":   m.network.Name,
				"processor": processorName,
			}).Debug("failed to get min/max stored blocks during initialization")

			continue
		}

		// Update metrics only if we have actual values
		if minBlock != nil && maxBlock != nil {
			m.log.WithFields(logrus.Fields{
				"network":   m.network.Name,
				"processor": processorName,
				"min_block": minBlock.Int64(),
				"max_block": maxBlock.Int64(),
			}).Info("Setting blocks stored metrics with actual values")
			common.BlocksStored.WithLabelValues(m.network.Name, processorName, "min").Set(float64(minBlock.Int64()))
			common.BlocksStored.WithLabelValues(m.network.Name, processorName, "max").Set(float64(maxBlock.Int64()))
		} else {
			// No blocks stored yet, skip setting metrics
			m.log.WithFields(logrus.Fields{
				"network":   m.network.Name,
				"processor": processorName,
			}).Debug("No blocks found, skipping metric initialization")
		}
	}
}

// updateBlocksStoredMetrics periodically updates the blocks stored metrics for all processors.
func (m *Manager) updateBlocksStoredMetrics(ctx context.Context) {
	// Iterate through all registered processors
	for processorName := range m.processors {
		// Query min/max blocks for each processor
		minBlock, maxBlock, err := m.state.GetMinMaxStoredBlocks(ctx, m.network.Name, processorName)
		if err != nil {
			m.log.WithError(err).WithFields(logrus.Fields{
				"network":   m.network.Name,
				"processor": processorName,
			}).Debug("failed to get min/max stored blocks")

			continue
		}

		// Update metrics only if values exist
		if minBlock != nil && maxBlock != nil {
			common.BlocksStored.WithLabelValues(m.network.Name, processorName, "min").Set(float64(minBlock.Int64()))
			common.BlocksStored.WithLabelValues(m.network.Name, processorName, "max").Set(float64(maxBlock.Int64()))
		}
	}
}

// checkStaleBlocks clears a processor's stale blocks so its next ProcessNextBlock re-enqueues them.
func (m *Manager) checkStaleBlocks(ctx context.Context, processorName string, processor tracker.BlockProcessor) {
	if !m.config.StaleBlockDetection.Enabled {
		return
	}

	completionTracker := processor.GetCompletionTracker()
	if completionTracker == nil {
		return
	}

	queueWait, err := m.longestQueueWait(processorName)
	if err != nil {
		m.log.WithError(err).WithField("processor", processorName).Warn("Failed to read queue wait, skipping stale block check")

		return
	}

	staleBlocks, err := completionTracker.GetStaleBlocks(ctx, m.network.Name, processorName, m.config.Mode, queueWait)
	if err != nil {
		m.log.WithError(err).WithField("processor", processorName).Warn("Failed to get stale blocks")

		return
	}

	for _, blockNum := range staleBlocks {
		m.log.WithFields(logrus.Fields{
			"processor":    processorName,
			"block_number": blockNum,
		}).Warn("Stale block detected - clearing for re-processing")

		if clearErr := completionTracker.ClearBlock(ctx, blockNum, m.network.Name, processorName, m.config.Mode); clearErr != nil {
			m.log.WithError(clearErr).WithFields(logrus.Fields{
				"processor":    processorName,
				"block_number": blockNum,
			}).Error("Failed to clear stale block")
		}
	}

	if len(staleBlocks) > 0 {
		m.log.WithFields(logrus.Fields{
			"processor":    processorName,
			"stale_count":  len(staleBlocks),
			"stale_blocks": staleBlocks,
		}).Info("Cleared stale blocks for re-processing")
	}
}

// checkGaps finds gaps in a processor's processed blocks and reprocesses them.
// It detects two types of gaps:
//   - Incomplete: blocks with a row in DB but complete=0 (use ReprocessBlock)
//   - Missing: blocks with no row at all (use ProcessBlock)
func (m *Manager) checkGaps(ctx context.Context, processorName string, processor tracker.BlockProcessor) {
	if !m.config.GapDetection.Enabled {
		return
	}

	// Get current block from execution node
	node := m.pool.GetHealthyExecutionNode()
	if node == nil {
		m.log.Warn("No healthy execution node for gap scan")

		return
	}

	latestBlockNum, err := node.BlockNumber(ctx)
	if err != nil || latestBlockNum == nil {
		m.log.WithError(err).Warn("Failed to get current block for gap scan")

		return
	}

	currentBlock := *latestBlockNum

	limiter := processor.GetLimiter()
	if limiter == nil {
		return
	}

	gapResult, gapErr := limiter.GetGaps(
		ctx,
		currentBlock,
		m.config.GapDetection.LookbackRange,
		m.config.GapDetection.BatchSize,
	)
	if gapErr != nil {
		m.log.WithError(gapErr).WithField("processor", processorName).Warn("Failed to scan for gaps")

		return
	}

	// Record scan duration metric
	common.GapScanDuration.WithLabelValues(m.network.Name, processorName).Observe(gapResult.ScanDuration.Seconds())

	// Record gap counts
	common.GapsFound.WithLabelValues(m.network.Name, processorName, "incomplete").Set(float64(len(gapResult.Incomplete)))
	common.GapsFound.WithLabelValues(m.network.Name, processorName, "missing").Set(float64(len(gapResult.Missing)))

	if len(gapResult.Incomplete) > 0 {
		common.GapsDetected.WithLabelValues(m.network.Name, processorName, "incomplete").Add(float64(len(gapResult.Incomplete)))
	}

	if len(gapResult.Missing) > 0 {
		common.GapsDetected.WithLabelValues(m.network.Name, processorName, "missing").Add(float64(len(gapResult.Missing)))
	}

	totalGaps := len(gapResult.Incomplete) + len(gapResult.Missing)
	if totalGaps == 0 {
		return
	}

	m.log.WithFields(logrus.Fields{
		"processor":        processorName,
		"incomplete_count": len(gapResult.Incomplete),
		"missing_count":    len(gapResult.Missing),
		"current_block":    currentBlock,
	}).Info("Detected gaps, processing")

	// Handle INCOMPLETE blocks -> ReprocessBlock (row exists, just stuck)
	for _, gapBlock := range gapResult.Incomplete {
		// Skip if block already has active Redis tracking (being processed)
		hasTracking, trackErr := processor.GetCompletionTracker().HasBlockTracking(
			ctx, gapBlock, m.network.Name, processorName, m.config.Mode)
		if trackErr != nil {
			m.log.WithError(trackErr).WithField("block", gapBlock).Debug("Failed to check block tracking")
		}

		if hasTracking {
			m.log.WithFields(logrus.Fields{
				"processor": processorName,
				"block":     gapBlock,
			}).Debug("Skipping incomplete block - already has active Redis tracking")

			continue
		}

		// Re-verify block is still incomplete in ClickHouse.
		// This closes a race window where a block completes between
		// the gap scan query and now (Redis tracking cleaned up).
		isComplete, completeErr := m.state.IsBlockComplete(ctx, gapBlock, m.network.Name, processorName)
		if completeErr != nil {
			m.log.WithError(completeErr).WithField("block", gapBlock).Debug("Failed to verify block complete status")
		}

		if isComplete {
			m.log.WithFields(logrus.Fields{
				"processor": processorName,
				"block":     gapBlock,
			}).Debug("Skipping incomplete block - completed during gap scan (race avoided)")

			continue
		}

		if reprocessErr := processor.ReprocessBlock(ctx, gapBlock); reprocessErr != nil {
			m.log.WithError(reprocessErr).WithFields(logrus.Fields{
				"processor": processorName,
				"block":     gapBlock,
				"gap_type":  "incomplete",
			}).Warn("Failed to reprocess incomplete block")

			common.GapsReprocessed.WithLabelValues(m.network.Name, processorName, "incomplete", "error").Inc()
		} else {
			common.GapsReprocessed.WithLabelValues(m.network.Name, processorName, "incomplete", "success").Inc()
		}
	}

	// Handle MISSING blocks -> ProcessBlock (no row, needs full processing)
	for _, gapBlock := range gapResult.Missing {
		// Fetch the block first
		block, fetchErr := node.BlockByNumber(ctx, new(big.Int).SetUint64(gapBlock))
		if fetchErr != nil {
			m.log.WithError(fetchErr).WithFields(logrus.Fields{
				"processor": processorName,
				"block":     gapBlock,
				"gap_type":  "missing",
			}).Warn("Failed to fetch missing block")

			common.GapsReprocessed.WithLabelValues(m.network.Name, processorName, "missing", "error").Inc()

			continue
		}

		if processErr := processor.ProcessBlock(ctx, block); processErr != nil {
			m.log.WithError(processErr).WithFields(logrus.Fields{
				"processor": processorName,
				"block":     gapBlock,
				"gap_type":  "missing",
			}).Warn("Failed to process missing block")

			common.GapsReprocessed.WithLabelValues(m.network.Name, processorName, "missing", "error").Inc()
		} else {
			common.GapsReprocessed.WithLabelValues(m.network.Name, processorName, "missing", "success").Inc()
		}
	}
}
