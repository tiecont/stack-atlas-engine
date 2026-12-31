package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
)

const (
	kafkaClientMaxAttempts         = 3
	defaultDialTimeout             = 10 * time.Second
	defaultBrokerReadyProbeTimeout = 1500 * time.Millisecond
	defaultWriterBatchSize         = 1
	defaultWriterBatchTimeout      = 10 * time.Millisecond
	defaultMaxTransientAttempts    = 5
	defaultExhaustionCommitRetries = 3
)

// errPartitionRevoked signals that the partition or consumer-group generation
// owning an in-flight record has ended; stale workers stop retrying immediately
// without committing outdated offsets.
var errPartitionRevoked = errors.New("kafka partition revoked or generation ended")

type commitEpochContextKey struct{}

type commitEpochToken struct {
	tracker *partitionWatermarkTracker
	epoch   uint64
}

func withCommitEpoch(ctx context.Context, tracker *partitionWatermarkTracker, epoch uint64) context.Context {
	return context.WithValue(ctx, commitEpochContextKey{}, commitEpochToken{tracker: tracker, epoch: epoch})
}

func commitEpochFromContext(ctx context.Context) (commitEpochToken, bool) {
	tok, ok := ctx.Value(commitEpochContextKey{}).(commitEpochToken)
	return tok, ok
}

type QuarantineEncoder interface {
	// EncodeInvalid must retain the original request bytes and failure reason.
	EncodeInvalid(ctx context.Context, request Record, cause error) (Record, error)
}

type messageReader interface {
	FetchMessage(context.Context) (kafkago.Message, error)
	CommitMessages(context.Context, ...kafkago.Message) error
	Close() error
}

type partitionMessageReader interface {
	FetchMessage(context.Context) (kafkago.Message, error)
	SetOffset(int64) error
	Close() error
}

type consumerGroupSource interface {
	Next(context.Context) (groupGeneration, error)
	Close() error
}

type groupGeneration interface {
	ID() int32
	Assignments() map[string][]kafkago.PartitionAssignment
	CommitOffset(ctx context.Context, topic string, partition int, offset int64) error
	Start(fn func(ctx context.Context))
}

type kafkaConsumerGroupAdapter struct {
	group *kafkago.ConsumerGroup
}

func (a *kafkaConsumerGroupAdapter) Next(ctx context.Context) (groupGeneration, error) {
	gen, err := a.group.Next(ctx)
	if err != nil {
		return nil, err
	}
	return &kafkaGenerationAdapter{gen: gen}, nil
}

func (a *kafkaConsumerGroupAdapter) Close() error {
	return a.group.Close()
}

type kafkaGenerationAdapter struct {
	gen *kafkago.Generation
}

func (g *kafkaGenerationAdapter) ID() int32 {
	return g.gen.ID
}

func (g *kafkaGenerationAdapter) Assignments() map[string][]kafkago.PartitionAssignment {
	return g.gen.Assignments
}

func (g *kafkaGenerationAdapter) CommitOffset(_ context.Context, topic string, partition int, offset int64) error {
	// Kafka commits the next offset to consume (processed offset + 1).
	return g.gen.CommitOffsets(map[string]map[int]int64{
		topic: {partition: offset + 1},
	})
}

func (g *kafkaGenerationAdapter) Start(fn func(ctx context.Context)) {
	g.gen.Start(fn)
}

type messageWriter interface {
	WriteMessages(context.Context, ...kafkago.Message) error
	Close() error
}

type idleConnectionCloser interface {
	CloseIdleConnections()
}

// TransportOption configures optional behavior on Transport.
type TransportOption func(*Transport)

// WithShutdownTimeout sets the maximum duration allowed to drain in-flight
// records after the intake context is canceled.
func WithShutdownTimeout(timeout time.Duration) TransportOption {
	return func(t *Transport) {
		if timeout > 0 {
			t.shutdownTimeout = timeout
		}
	}
}

// WithMaxConcurrentJobs configures the bounded worker pool size used by
// Transport.Run while maintaining strict per-partition ordered offset commits.
func WithMaxConcurrentJobs(n int) TransportOption {
	return func(t *Transport) {
		if n > 0 {
			t.maxConcurrentJobs = n
		}
	}
}

// WithMaxTransientAttempts bounds the maximum number of transient delivery
// attempts per record before routing it to execution.dlq.v1 with
// failure_class="transient_exhausted" and emitting terminal StatusSystemError.
func WithMaxTransientAttempts(n int) TransportOption {
	return func(t *Transport) {
		if n > 0 {
			t.maxTransientAttempts = n
		}
	}
}

// WithMaxPendingPerPartition caps the number of uncommitted records tracked
// concurrently per partition to bound memory when an earlier offset stalls.
func WithMaxPendingPerPartition(n int) TransportOption {
	return func(t *Transport) {
		if n > 0 {
			t.maxPendingPerPartition = n
		}
	}
}

type Transport struct {
	brokers                []string
	groupID                string
	requestTopic           string
	dialer                 *kafkago.Dialer
	reader                 messageReader
	groupFactory           func() (consumerGroupSource, error)
	partitionReaderFactory func(topic string, partition int) partitionMessageReader
	probeBrokerFn          func(ctx context.Context, broker string) error
	resultWriter           messageWriter
	quarantineWriter       messageWriter
	quarantineCodec        QuarantineEncoder
	backoff                time.Duration
	shutdownTimeout        time.Duration
	maxConcurrentJobs      int
	maxTransientAttempts   int
	maxPendingPerPartition int
	connections            idleConnectionCloser

	closed atomic.Bool

	groupMu     sync.Mutex
	activeGroup consumerGroupSource

	trackerMu     sync.RWMutex
	activeTracker *partitionWatermarkTracker
	activeCommit  func(context.Context, Record) error
}

func NewTransport(
	cfg config.KafkaConfig,
	quarantineCodec QuarantineEncoder,
	tlsConfig *tls.Config,
	saslMechanism sasl.Mechanism,
	opts ...TransportOption,
) (*Transport, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if quarantineCodec == nil {
		return nil, errors.New("Kafka quarantine codec must not be nil")
	}
	for _, broker := range cfg.Brokers {
		if strings.TrimSpace(broker) != broker {
			return nil, errors.New("Kafka broker addresses must not contain surrounding whitespace")
		}
	}

	t := &Transport{
		brokers:              slices.Clone(cfg.Brokers),
		groupID:              cfg.GroupID,
		requestTopic:         cfg.RequestTopic,
		quarantineCodec:      quarantineCodec,
		backoff:              cfg.RetryBackoff,
		maxConcurrentJobs:    config.DefaultMaxConcurrentJobs,
		maxTransientAttempts: defaultMaxTransientAttempts,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(t)
		}
	}

	queueCap := t.maxConcurrentJobs * 2
	if queueCap < 4 {
		queueCap = 4
	}

	transport := &kafkago.Transport{
		DialTimeout: defaultDialTimeout,
		TLS:         tlsConfig,
		SASL:        saslMechanism,
	}
	dialer := &kafkago.Dialer{
		Timeout:       defaultDialTimeout,
		TLS:           tlsConfig,
		SASLMechanism: saslMechanism,
	}

	brokersCopy := slices.Clone(cfg.Brokers)
	t.groupFactory = func() (consumerGroupSource, error) {
		cg, err := kafkago.NewConsumerGroup(kafkago.ConsumerGroupConfig{
			ID:                    cfg.GroupID,
			Brokers:               brokersCopy,
			Dialer:                dialer,
			Topics:                []string{cfg.RequestTopic},
			WatchPartitionChanges: true,
			StartOffset:           kafkago.FirstOffset,
		})
		if err != nil {
			return nil, err
		}
		return &kafkaConsumerGroupAdapter{group: cg}, nil
	}
	t.partitionReaderFactory = func(topic string, partition int) partitionMessageReader {
		return kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:       brokersCopy,
			Topic:         topic,
			Partition:     partition,
			Dialer:        dialer,
			QueueCapacity: queueCap,
			MaxAttempts:   kafkaClientMaxAttempts,
		})
	}

	resultWriter := newWriter(cfg.Brokers, cfg.ResultTopic, transport)
	quarantineWriter := newWriter(cfg.Brokers, cfg.QuarantineTopic, transport)

	t.dialer = dialer
	t.resultWriter = resultWriter
	t.quarantineWriter = quarantineWriter
	t.connections = transport
	return t, nil
}

func newWriter(brokers []string, topic string, transport *kafkago.Transport) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:                   kafkago.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafkago.Hash{},
		BatchSize:              defaultWriterBatchSize,
		BatchTimeout:           defaultWriterBatchTimeout,
		MaxAttempts:            kafkaClientMaxAttempts,
		RequiredAcks:           kafkago.RequireAll,
		Async:                  false,
		AllowAutoTopicCreation: false,
		Transport:              transport,
	}
}

// Ready probes all configured Kafka brokers concurrently with a bounded
// per-broker timeout, succeeding immediately on the first healthy broker so a
// single blackholed broker never exhausts /readyz or causes false 503s.
func (t *Transport) Ready(ctx context.Context) error {
	if t == nil || t.closed.Load() {
		return errors.New("Kafka transport is closed")
	}
	if len(t.brokers) == 0 {
		return nil
	}
	probeFn := t.probeBrokerFn
	if probeFn == nil {
		if t.dialer == nil {
			return nil
		}
		probeFn = t.defaultProbeBroker
	}

	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type probeOutcome struct {
		broker string
		err    error
	}
	results := make(chan probeOutcome, len(t.brokers))
	for _, broker := range t.brokers {
		go func(addr string) {
			bCtx, bCancel := context.WithTimeout(probeCtx, defaultBrokerReadyProbeTimeout)
			defer bCancel()
			results <- probeOutcome{broker: addr, err: probeFn(bCtx, addr)}
		}(broker)
	}

	var errs []error
	for range t.brokers {
		out := <-results
		if out.err == nil {
			cancel()
			return nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", out.broker, out.err))
	}
	return fmt.Errorf("Kafka brokers unreachable: %w", errors.Join(errs...))
}

func (t *Transport) defaultProbeBroker(ctx context.Context, broker string) error {
	conn, err := t.dialer.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	_, err = conn.ApiVersions()
	return err
}

func (t *Transport) Publish(ctx context.Context, record Record) error {
	if err := t.resultWriter.WriteMessages(ctx, messageForWrite(record)); err != nil {
		return classifyBrokerError(err)
	}
	return nil
}

func (t *Transport) PublishInvalid(ctx context.Context, request Record, cause error) error {
	encoded, err := t.quarantineCodec.EncodeInvalid(ctx, request, cause)
	if err != nil {
		if _, classified := execution.FailureClassOf(err); classified {
			return err
		}
		return failure(execution.FailurePermanentPlatform, err)
	}
	if err := t.quarantineWriter.WriteMessages(ctx, messageForWrite(encoded)); err != nil {
		return classifyBrokerError(err)
	}
	return nil
}

// Commit commits the record offset. Inside Transport.Run, it routes through the
// generation/epoch-scoped per-partition ordered watermark tracker so offsets are
// NEVER committed out of order and revoked-partition commits are discarded.
func (t *Transport) Commit(ctx context.Context, record Record) error {
	t.trackerMu.RLock()
	activeTracker := t.activeTracker
	activeCommit := t.activeCommit
	t.trackerMu.RUnlock()

	if tok, ok := commitEpochFromContext(ctx); ok && tok.tracker != nil {
		if activeTracker != tok.tracker {
			return errPartitionRevoked
		}
		commitFn := activeCommit
		if commitFn == nil && t.reader != nil {
			commitFn = t.commitViaReader
		}
		return tok.tracker.Commit(ctx, record, tok.epoch, commitFn)
	}

	commitFn := activeCommit
	if commitFn == nil && t.reader != nil {
		commitFn = t.commitViaReader
	}
	if activeTracker != nil {
		return activeTracker.Commit(ctx, record, 0, commitFn)
	}
	if commitFn == nil {
		return errors.New("Kafka committer unavailable")
	}
	return commitFn(ctx, record)
}

func (t *Transport) commitViaReader(commitCtx context.Context, target Record) error {
	if err := t.reader.CommitMessages(commitCtx, messageFromRecord(target)); err != nil {
		return classifyBrokerError(err)
	}
	return nil
}

func (t *Transport) effectiveConcurrency() int {
	if t.maxConcurrentJobs < 1 {
		return 1
	}
	return t.maxConcurrentJobs
}

func (t *Transport) effectiveMaxPending() int {
	if t.maxPendingPerPartition > 0 {
		return t.maxPendingPerPartition
	}
	capVal := t.effectiveConcurrency() * 4
	if capVal < 16 {
		capVal = 16
	}
	return capVal
}

func (t *Transport) effectiveMaxTransientAttempts() int {
	if t.maxTransientAttempts > 0 {
		return t.maxTransientAttempts
	}
	return defaultMaxTransientAttempts
}

// Run fetches records and dispatches them to a bounded concurrent worker pool
// while tracking per-partition offset watermarks so commits advance strictly in
// contiguous offset order. When configured via NewTransport, it runs a
// generation-scoped Kafka ConsumerGroup loop that evicts revoked partitions and
// cancels stale workers immediately upon rebalance.
func (t *Transport) Run(ctx context.Context, consumer *Consumer) error {
	if consumer == nil {
		return errors.New("Kafka request consumer must not be nil")
	}
	if t.reader == nil && t.groupFactory != nil {
		return t.runConsumerGroup(ctx, consumer)
	}
	if t.reader == nil {
		return errors.New("Kafka reader or consumer group must be configured")
	}
	return t.runDirectReader(ctx, consumer)
}

func (t *Transport) runConsumerGroup(ctx context.Context, consumer *Consumer) error {
	cg, err := t.groupFactory()
	if err != nil {
		return classifyBrokerError(err)
	}
	t.groupMu.Lock()
	if t.closed.Load() {
		t.groupMu.Unlock()
		_ = cg.Close()
		return nil
	}
	t.activeGroup = cg
	t.groupMu.Unlock()
	defer func() {
		t.groupMu.Lock()
		if t.activeGroup == cg {
			t.activeGroup = nil
		}
		t.groupMu.Unlock()
		_ = cg.Close()
	}()

	poolCtx, cancelPool := context.WithCancelCause(ctx)
	defer cancelPool(nil)

	sem := make(chan struct{}, t.effectiveConcurrency())
	maxPending := t.effectiveMaxPending()

	var fatalMu sync.Mutex
	var fatalErr error
	recordFatal := func(err error) {
		if err == nil {
			return
		}
		fatalMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalMu.Unlock()
		cancelPool(err)
	}

	for {
		if poolCtx.Err() != nil {
			break
		}
		gen, err := cg.Next(poolCtx)
		if err != nil {
			if poolCtx.Err() != nil || errors.Is(err, kafkago.ErrGroupClosed) || t.closed.Load() {
				break
			}
			classified := classifyBrokerError(err)
			if execution.PolicyFor(classified) != execution.PolicyRetry {
				recordFatal(classified)
				break
			}
			if !waitForRetry(poolCtx, t.backoff) {
				break
			}
			continue
		}

		// Each consumer group generation owns its own isolated watermark tracker
		// and worker WaitGroup; when the generation ends (rebalance/revocation),
		// its tracker is detached and discarded completely — zero leak, zero stale commits.
		tracker := newPartitionWatermarkTracker(maxPending)
		commitFn := func(commitCtx context.Context, target Record) error {
			if commitCtx.Err() != nil {
				return failure(execution.FailureTransientPlatform, commitCtx.Err())
			}
			if err := gen.CommitOffset(commitCtx, target.Topic, target.Partition, target.Offset); err != nil {
				if errors.Is(err, kafkago.ErrGenerationEnded) {
					return errPartitionRevoked
				}
				return classifyBrokerError(err)
			}
			return nil
		}

		t.trackerMu.Lock()
		t.activeTracker = tracker
		t.activeCommit = commitFn
		t.trackerMu.Unlock()

		var genWorkers sync.WaitGroup
		var genReaders sync.WaitGroup

		assignments := gen.Assignments()
		for topic, parts := range assignments {
			for _, assignment := range parts {
				partTopic := topic
				partAssign := assignment
				genReaders.Add(1)
				gen.Start(func(genCtx context.Context) {
					defer genReaders.Done()
					t.consumeAssignedPartition(
						poolCtx,
						genCtx,
						partTopic,
						partAssign,
						consumer,
						tracker,
						sem,
						&genWorkers,
						recordFatal,
					)
				})
			}
		}

		// Watch poolCtx cancellation so a generation exits promptly on process shutdown.
		genDone := make(chan struct{})
		go func() {
			genReaders.Wait()
			close(genDone)
		}()

		select {
		case <-genDone:
		case <-poolCtx.Done():
			_ = cg.Close()
			<-genDone
		}

		// Evict all partition watermarks for the ended generation and wait for
		// all workers launched under this generation to drain cleanly.
		tracker.ResetAll()
		genWorkers.Wait()

		t.trackerMu.Lock()
		if t.activeTracker == tracker {
			t.activeTracker = nil
			t.activeCommit = nil
		}
		t.trackerMu.Unlock()
	}

	fatalMu.Lock()
	defer fatalMu.Unlock()
	return fatalErr
}

func (t *Transport) consumeAssignedPartition(
	poolCtx context.Context,
	genCtx context.Context,
	topic string,
	assignment kafkago.PartitionAssignment,
	consumer *Consumer,
	tracker *partitionWatermarkTracker,
	sem chan struct{},
	workersWG *sync.WaitGroup,
	recordFatal func(error),
) {
	if t.partitionReaderFactory == nil {
		recordFatal(failure(execution.FailurePermanentPlatform, errors.New("partition reader factory not configured")))
		return
	}
	pr := t.partitionReaderFactory(topic, assignment.ID)
	defer func() { _ = pr.Close() }()

	if err := pr.SetOffset(assignment.Offset); err != nil {
		if genCtx.Err() == nil && poolCtx.Err() == nil {
			classified := classifyBrokerError(err)
			if execution.PolicyFor(classified) != execution.PolicyRetry {
				recordFatal(classified)
			}
		}
		return
	}

	fetchCtx, cancelFetch := context.WithCancel(genCtx)
	defer cancelFetch()
	stopWatch := make(chan struct{})
	go func() {
		select {
		case <-poolCtx.Done():
			cancelFetch()
		case <-stopWatch:
		}
	}()
	defer close(stopWatch)

	for {
		select {
		case <-fetchCtx.Done():
			return
		case sem <- struct{}{}:
		}
		if fetchCtx.Err() != nil {
			<-sem
			return
		}

		msg, err := pr.FetchMessage(fetchCtx)
		if err != nil {
			<-sem
			if fetchCtx.Err() != nil || t.closed.Load() {
				return
			}
			classified := classifyBrokerError(err)
			if execution.PolicyFor(classified) != execution.PolicyRetry {
				recordFatal(classified)
				return
			}
			if !waitForRetry(fetchCtx, t.backoff) {
				return
			}
			continue
		}

		record := recordFromMessage(msg)
		if record.Topic == "" {
			record.Topic = topic
		}
		epoch, partCtx, regErr := tracker.Register(fetchCtx, record)
		if regErr != nil {
			<-sem
			return
		}

		workersWG.Add(1)
		go func(rec Record, ep uint64, pCtx context.Context) {
			defer workersWG.Done()
			defer func() { <-sem }()
			if err := t.handleWithDrain(poolCtx, genCtx, pCtx, tracker, ep, consumer, rec); err != nil {
				recordFatal(err)
			}
		}(record, epoch, partCtx)
	}
}

func (t *Transport) runDirectReader(ctx context.Context, consumer *Consumer) error {
	tracker := newPartitionWatermarkTracker(t.effectiveMaxPending())
	t.trackerMu.Lock()
	t.activeTracker = tracker
	t.activeCommit = t.commitViaReader
	t.trackerMu.Unlock()
	defer func() {
		tracker.ResetAll()
		t.trackerMu.Lock()
		if t.activeTracker == tracker {
			t.activeTracker = nil
			t.activeCommit = nil
		}
		t.trackerMu.Unlock()
	}()

	poolCtx, cancelPool := context.WithCancelCause(ctx)
	defer cancelPool(nil)

	sem := make(chan struct{}, t.effectiveConcurrency())
	var wg sync.WaitGroup

	var fatalMu sync.Mutex
	var fatalErr error
	recordFatal := func(err error) {
		if err == nil {
			return
		}
		fatalMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalMu.Unlock()
		cancelPool(err)
	}

fetchLoop:
	for {
		// Acquire a bounded worker slot BEFORE fetching so in-flight concurrency
		// never exceeds maxConcurrentJobs and shutdown stops intake immediately.
		select {
		case <-poolCtx.Done():
			break fetchLoop
		case sem <- struct{}{}:
		}
		if poolCtx.Err() != nil {
			<-sem
			break fetchLoop
		}

		message, err := t.reader.FetchMessage(poolCtx)
		if err != nil {
			<-sem
			if poolCtx.Err() != nil || (t.closed.Load() && errors.Is(err, io.EOF)) {
				break fetchLoop
			}
			if isRebalanceBrokerError(err) {
				tracker.ResetAll()
			}
			classified := classifyBrokerError(err)
			if execution.PolicyFor(classified) != execution.PolicyRetry {
				recordFatal(classified)
				break fetchLoop
			}
			if !waitForRetry(poolCtx, t.backoff) {
				break fetchLoop
			}
			continue
		}

		record := recordFromMessage(message)
		epoch, partCtx, regErr := tracker.Register(poolCtx, record)
		if regErr != nil {
			<-sem
			break fetchLoop
		}

		wg.Add(1)
		go func(rec Record, ep uint64, pCtx context.Context) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := t.handleWithDrain(poolCtx, poolCtx, pCtx, tracker, ep, consumer, rec); err != nil {
				recordFatal(err)
			}
		}(record, epoch, partCtx)
	}

	wg.Wait()
	fatalMu.Lock()
	defer fatalMu.Unlock()
	return fatalErr
}

func (t *Transport) handleWithDrain(
	intakeCtx context.Context,
	genCtx context.Context,
	partCtx context.Context,
	tracker *partitionWatermarkTracker,
	epoch uint64,
	consumer *Consumer,
	record Record,
) error {
	maxAttempts := t.effectiveMaxTransientAttempts()
	state := &ProcessingState{}

	// retryCtx cancels immediately if either process intake OR partition/generation ends.
	retryCtx, cancelRetry := context.WithCancel(intakeCtx)
	defer cancelRetry()
	stopWatch := make(chan struct{})
	go func() {
		select {
		case <-genCtx.Done():
			cancelRetry()
		case <-partCtx.Done():
			cancelRetry()
		case <-stopWatch:
		}
	}()
	defer close(stopWatch)

	for attempt := 0; ; attempt++ {
		handleCtx, stopDrain := t.recordContext(intakeCtx, genCtx, partCtx)
		handleCtx = withCommitEpoch(handleCtx, tracker, epoch)
		err := consumer.HandleWithState(handleCtx, record, state)
		stopDrain()
		if err == nil {
			return nil
		}
		if errors.Is(err, errPartitionRevoked) || errors.Is(err, kafkago.ErrGenerationEnded) {
			return nil
		}
		if retryCtx.Err() != nil {
			return nil
		}
		if execution.PolicyFor(err) != execution.PolicyRetry {
			return err
		}

		// Bounded transient retries: once maxAttempts are exhausted, route to
		// execution.dlq.v1 (failure_class="transient_exhausted") + StatusSystemError + commit!
		if attempt+1 >= maxAttempts {
			return t.exhaustRecordWithDrain(intakeCtx, genCtx, partCtx, retryCtx, tracker, epoch, consumer, record, err, state)
		}

		delay := jitteredBackoff(t.backoff, attempt)
		if !waitForRetry(retryCtx, delay) {
			return nil
		}
	}
}

func (t *Transport) exhaustRecordWithDrain(
	intakeCtx context.Context,
	genCtx context.Context,
	partCtx context.Context,
	retryCtx context.Context,
	tracker *partitionWatermarkTracker,
	epoch uint64,
	consumer *Consumer,
	record Record,
	lastErr error,
	state *ProcessingState,
) error {
	var exhaustErr error
	for exAttempt := 0; exAttempt < defaultExhaustionCommitRetries; exAttempt++ {
		exCtx, stopDrain := t.recordContext(intakeCtx, genCtx, partCtx)
		exCtx = withCommitEpoch(exCtx, tracker, epoch)
		exhaustErr = consumer.ExhaustTransient(exCtx, record, lastErr, state)
		stopDrain()
		if exhaustErr == nil {
			return nil
		}
		if errors.Is(exhaustErr, errPartitionRevoked) || errors.Is(exhaustErr, kafkago.ErrGenerationEnded) || retryCtx.Err() != nil {
			return nil
		}
		if execution.PolicyFor(exhaustErr) != execution.PolicyRetry {
			return exhaustErr
		}
		if exAttempt+1 < defaultExhaustionCommitRetries {
			if !waitForRetry(retryCtx, jitteredBackoff(t.backoff, exAttempt)) {
				return nil
			}
		}
	}
	return failure(execution.FailurePermanentPlatform, fmt.Errorf("exhausted transient retries and failed DLQ handoff: %w", exhaustErr))
}

func (t *Transport) recordContext(intakeCtx, genCtx, partCtx context.Context) (context.Context, func()) {
	if t.shutdownTimeout <= 0 {
		merged, cancel := context.WithCancel(intakeCtx)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-genCtx.Done():
				cancel()
			case <-partCtx.Done():
				cancel()
			case <-stop:
			}
		}()
		return merged, func() {
			close(stop)
			wg.Wait()
			cancel()
		}
	}

	drainCtx, cancelDrain := context.WithCancelCause(context.Background())
	stopWatch := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-partCtx.Done():
			cancelDrain(errPartitionRevoked)
		case <-genCtx.Done():
			// If generation ended due to rebalance (intakeCtx still live), cancel
			// promptly so the group finishes rebalancing cleanly. If due to shutdown
			// (intakeCtx also done), allow the bounded shutdown drain window.
			if intakeCtx.Err() == nil {
				cancelDrain(errPartitionRevoked)
				return
			}
			t.waitDrainWindow(stopWatch, cancelDrain)
		case <-intakeCtx.Done():
			t.waitDrainWindow(stopWatch, cancelDrain)
		case <-stopWatch:
		}
	}()

	return drainCtx, func() {
		close(stopWatch)
		wg.Wait()
		cancelDrain(nil)
	}
}

func (t *Transport) waitDrainWindow(stopWatch <-chan struct{}, cancelDrain context.CancelCauseFunc) {
	timer := time.NewTimer(t.shutdownTimeout)
	defer timer.Stop()
	select {
	case <-timer.C:
		cancelDrain(context.DeadlineExceeded)
	case <-stopWatch:
	}
}

func (t *Transport) Close() error {
	t.closed.Store(true)
	var errs []error
	t.groupMu.Lock()
	cg := t.activeGroup
	t.groupMu.Unlock()
	if cg != nil {
		errs = append(errs, cg.Close())
	}
	if t.reader != nil {
		errs = append(errs, t.reader.Close())
	}
	if t.resultWriter != nil {
		errs = append(errs, t.resultWriter.Close())
	}
	if t.quarantineWriter != nil {
		errs = append(errs, t.quarantineWriter.Close())
	}
	if t.connections != nil {
		errs = append(errs, closeConnections(t.connections))
	}
	return errors.Join(errs...)
}

func closeConnections(closer idleConnectionCloser) error {
	closer.CloseIdleConnections()
	return nil
}

func waitForRetry(ctx context.Context, backoff time.Duration) bool {
	if backoff <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func recordFromMessage(message kafkago.Message) Record {
	headers := make([]Header, len(message.Headers))
	for i, header := range message.Headers {
		headers[i] = Header{Key: header.Key, Value: append([]byte(nil), header.Value...)}
	}
	return Record{
		Topic:     message.Topic,
		Partition: message.Partition,
		Offset:    message.Offset,
		Timestamp: message.Time,
		Key:       append([]byte(nil), message.Key...),
		Value:     append([]byte(nil), message.Value...),
		Headers:   headers,
	}
}

func messageFromRecord(record Record) kafkago.Message {
	headers := make([]kafkago.Header, len(record.Headers))
	for i, header := range record.Headers {
		headers[i] = kafkago.Header{Key: header.Key, Value: append([]byte(nil), header.Value...)}
	}
	return kafkago.Message{
		Topic:     record.Topic,
		Partition: record.Partition,
		Offset:    record.Offset,
		Time:      record.Timestamp,
		Key:       append([]byte(nil), record.Key...),
		Value:     append([]byte(nil), record.Value...),
		Headers:   headers,
	}
}

func messageForWrite(record Record) kafkago.Message {
	message := messageFromRecord(record)
	message.Topic = "" // Writers are pinned to their configured destination topic.
	message.Partition = 0
	message.Offset = 0
	message.Time = time.Time{}
	return message
}

func classifyBrokerError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errPartitionRevoked) || errors.Is(err, kafkago.ErrGenerationEnded) {
		return errPartitionRevoked
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failure(execution.FailureTransientPlatform, err)
	}
	class := execution.FailurePermanentPlatform
	if brokerErrorIsTransient(err) {
		class = execution.FailureTransientPlatform
	}
	return failure(class, err)
}

func isRebalanceBrokerError(err error) bool {
	if errors.Is(err, kafkago.ErrGenerationEnded) || errors.Is(err, errPartitionRevoked) {
		return true
	}
	var kafkaErr kafkago.Error
	if errors.As(err, &kafkaErr) {
		switch kafkaErr {
		case kafkago.RebalanceInProgress,
			kafkago.IllegalGeneration,
			kafkago.UnknownMemberId,
			kafkago.NotCoordinatorForGroup:
			return true
		}
	}
	return false
}

func brokerErrorIsTransient(err error) bool {
	if writeErrors, ok := err.(kafkago.WriteErrors); ok {
		for _, writeErr := range writeErrors {
			if writeErr != nil && brokerErrorIsTransient(writeErr) {
				return true
			}
		}
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) {
		return true
	}
	var kafkaErr kafkago.Error
	if errors.As(err, &kafkaErr) {
		switch kafkaErr {
		case kafkago.RebalanceInProgress,
			kafkago.IllegalGeneration,
			kafkago.UnknownMemberId,
			kafkago.BrokerNotAvailable,
			kafkago.NotLeaderForPartition,
			kafkago.GroupCoordinatorNotAvailable,
			kafkago.NotCoordinatorForGroup:
			return true
		}
		return kafkaErr.Temporary() || kafkaErr.Timeout()
	}
	var networkErr net.Error
	return errors.As(err, &networkErr)
}

type partitionEntry struct {
	record Record
	done   bool
}

type partitionState struct {
	commitMu      sync.Mutex
	mu            sync.Mutex
	epoch         uint64
	epochCtx      context.Context
	cancelEpoch   context.CancelFunc
	entries       []*partitionEntry
	lastCommitted int64
	hasCommitted  bool
	notify        chan struct{}
}

func newPartitionState() *partitionState {
	ctx, cancel := context.WithCancel(context.Background())
	return &partitionState{
		epoch:       1,
		epochCtx:    ctx,
		cancelEpoch: cancel,
		notify:      make(chan struct{}),
	}
}

// resetLocked transitions the partition to a fresh epoch, canceling all prior
// in-flight workers for this partition and waking any blocked Register waiters.
// Caller must hold ps.mu.
func (ps *partitionState) resetLocked() {
	if ps.cancelEpoch != nil {
		ps.cancelEpoch()
	}
	ps.epoch++
	ps.epochCtx, ps.cancelEpoch = context.WithCancel(context.Background())
	ps.entries = nil
	ps.hasCommitted = false
	ps.broadcastLocked()
}

// broadcastLocked wakes all goroutines waiting on ps.notify. Caller must hold ps.mu.
func (ps *partitionState) broadcastLocked() {
	close(ps.notify)
	ps.notify = make(chan struct{})
}

type partitionWatermarkTracker struct {
	mu         sync.Mutex
	maxPending int
	partitions map[int]*partitionState
}

func newPartitionWatermarkTracker(maxPending int) *partitionWatermarkTracker {
	if maxPending < 1 {
		maxPending = 16
	}
	return &partitionWatermarkTracker{
		maxPending: maxPending,
		partitions: make(map[int]*partitionState),
	}
}

func (p *partitionWatermarkTracker) getOrCreate(partition int) *partitionState {
	p.mu.Lock()
	defer p.mu.Unlock()
	ps, ok := p.partitions[partition]
	if !ok {
		ps = newPartitionState()
		p.partitions[partition] = ps
	}
	return ps
}

// Register records a newly fetched offset for record.Partition, enforcing:
//  1. Per-partition uncommitted window cap with backpressure when full;
//  2. Strict offset monotonicity — if record.Offset <= last registered offset
//     (rebalance redelivery), the partition transitions to a new epoch, cancels
//     stale workers, and discards old uncommitted state so unfinished records
//     are never corrupted or silently pruned.
func (p *partitionWatermarkTracker) Register(ctx context.Context, record Record) (uint64, context.Context, error) {
	ps := p.getOrCreate(record.Partition)
	for {
		ps.mu.Lock()
		// Non-monotonic offset regression indicates a partition rebalance/redelivery.
		// Reset prior epoch state immediately so stale entries cannot corrupt watermarks.
		if len(ps.entries) > 0 && record.Offset <= ps.entries[len(ps.entries)-1].record.Offset {
			ps.resetLocked()
		} else if len(ps.entries) == 0 && ps.hasCommitted && record.Offset <= ps.lastCommitted {
			ps.resetLocked()
		}

		if len(ps.entries) < p.maxPending {
			ps.entries = append(ps.entries, &partitionEntry{record: record})
			ep := ps.epoch
			epCtx := ps.epochCtx
			ps.mu.Unlock()
			return ep, epCtx, nil
		}

		waitCh := ps.notify
		ps.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-waitCh:
		}
	}
}

// ResetPartition evicts tracked uncommitted offsets for one partition, bumps its
// epoch, and cancels any stale in-flight workers still operating on that partition.
func (p *partitionWatermarkTracker) ResetPartition(partition int) {
	p.mu.Lock()
	ps, ok := p.partitions[partition]
	p.mu.Unlock()
	if !ok {
		return
	}
	ps.mu.Lock()
	ps.resetLocked()
	ps.mu.Unlock()
}

// ResetAll cancels and evicts every tracked partition state (used on generation
// end or consumer-group rebalance).
func (p *partitionWatermarkTracker) ResetAll() {
	p.mu.Lock()
	all := make([]*partitionState, 0, len(p.partitions))
	for _, ps := range p.partitions {
		all = append(all, ps)
	}
	p.partitions = make(map[int]*partitionState)
	p.mu.Unlock()

	for _, ps := range all {
		ps.mu.Lock()
		ps.resetLocked()
		ps.mu.Unlock()
	}
}

func (p *partitionWatermarkTracker) pendingCount(partition int) int {
	p.mu.Lock()
	ps, ok := p.partitions[partition]
	p.mu.Unlock()
	if !ok {
		return 0
	}
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.entries)
}

func (p *partitionWatermarkTracker) Commit(
	ctx context.Context,
	record Record,
	epoch uint64,
	commitFn func(context.Context, Record) error,
) error {
	p.mu.Lock()
	ps, ok := p.partitions[record.Partition]
	p.mu.Unlock()
	if !ok {
		if epoch != 0 {
			return errPartitionRevoked
		}
		return commitFn(ctx, record)
	}

	found := false
	ps.mu.Lock()
	if epoch != 0 && ps.epoch != epoch {
		ps.mu.Unlock()
		return errPartitionRevoked
	}
	activeEpoch := ps.epoch
	for _, entry := range ps.entries {
		if entry.record.Offset == record.Offset {
			entry.done = true
			found = true
			break
		}
	}
	ps.mu.Unlock()
	if !found {
		if epoch != 0 {
			return errPartitionRevoked
		}
		return commitFn(ctx, record)
	}

	ps.commitMu.Lock()
	defer ps.commitMu.Unlock()

	ps.mu.Lock()
	if ps.epoch != activeEpoch {
		ps.mu.Unlock()
		return errPartitionRevoked
	}
	contiguous := 0
	for contiguous < len(ps.entries) && ps.entries[contiguous].done {
		contiguous++
	}
	if contiguous == 0 {
		ps.mu.Unlock()
		return nil
	}
	target := ps.entries[contiguous-1].record
	if ps.hasCommitted && target.Offset <= ps.lastCommitted {
		ps.mu.Unlock()
		return nil
	}
	ps.mu.Unlock()

	if err := commitFn(ctx, target); err != nil {
		if isRebalanceBrokerError(err) {
			ps.mu.Lock()
			if ps.epoch == activeEpoch {
				ps.resetLocked()
			}
			ps.mu.Unlock()
			return errPartitionRevoked
		}
		return err
	}

	ps.mu.Lock()
	if ps.epoch != activeEpoch {
		ps.mu.Unlock()
		return errPartitionRevoked
	}
	prune := 0
	for prune < len(ps.entries) && ps.entries[prune].record.Offset <= target.Offset {
		prune++
	}
	if prune > 0 {
		ps.entries = ps.entries[prune:]
		ps.broadcastLocked()
	}
	ps.lastCommitted = target.Offset
	ps.hasCommitted = true
	ps.mu.Unlock()
	return nil
}
