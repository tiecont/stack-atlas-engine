package kafka

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/config"
)

type fakeReader struct {
	mu         sync.Mutex
	message    kafkago.Message
	fetchCount int
	commits    []kafkago.Message
	cancel     context.CancelFunc
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	r.fetchCount++
	count := r.fetchCount
	msg := r.message
	r.mu.Unlock()
	if count == 1 {
		return msg, nil
	}
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *fakeReader) CommitMessages(_ context.Context, messages ...kafkago.Message) error {
	r.mu.Lock()
	r.commits = append(r.commits, messages...)
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (*fakeReader) Close() error { return nil }

type fakeWriter struct {
	mu       sync.Mutex
	messages []kafkago.Message
	results  []error
}

func (w *fakeWriter) WriteMessages(_ context.Context, messages ...kafkago.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.messages = append(w.messages, messages...)
	if len(w.results) == 0 {
		return nil
	}
	err := w.results[0]
	w.results = w.results[1:]
	return err
}

func (*fakeWriter) Close() error { return nil }

type fakeIdleCloser struct{ calls int }

func (c *fakeIdleCloser) CloseIdleConnections() { c.calls++ }

type temporaryNetworkError struct{}

func (temporaryNetworkError) Error() string   { return "temporary network failure" }
func (temporaryNetworkError) Timeout() bool   { return true }
func (temporaryNetworkError) Temporary() bool { return true }

var _ net.Error = temporaryNetworkError{}

func TestMessageConversionsPreserveRecordData(t *testing.T) {
	message := kafkago.Message{
		Topic:     "requests",
		Partition: 3,
		Offset:    22,
		Key:       []byte("key"),
		Value:     []byte("value"),
		Headers:   []kafkago.Header{{Key: "traceparent", Value: []byte("trace")}},
	}
	record := recordFromMessage(message)
	if record.Topic != message.Topic || record.Partition != message.Partition || record.Offset != message.Offset {
		t.Fatalf("record metadata = %+v, want topic/partition/offset from message", record)
	}
	if !reflect.DeepEqual(record.Key, message.Key) || !reflect.DeepEqual(record.Value, message.Value) || record.Headers[0].Key != message.Headers[0].Key || !reflect.DeepEqual(record.Headers[0].Value, message.Headers[0].Value) {
		t.Fatalf("record data = %+v, want message data preserved", record)
	}
	commitMessage := messageFromRecord(record)
	if commitMessage.Topic != message.Topic || commitMessage.Partition != message.Partition || commitMessage.Offset != message.Offset {
		t.Errorf("commit message metadata = %+v, want %+v", commitMessage, message)
	}
	writeMessage := messageForWrite(record)
	if writeMessage.Topic != "" || writeMessage.Partition != 0 || writeMessage.Offset != 0 {
		t.Errorf("writer message includes read-only metadata: %+v", writeMessage)
	}
	if !reflect.DeepEqual(writeMessage.Key, message.Key) || !reflect.DeepEqual(writeMessage.Value, message.Value) || !reflect.DeepEqual(writeMessage.Headers, message.Headers) {
		t.Errorf("writer message lost key/value/headers: %+v", writeMessage)
	}
}

func TestClassifyBrokerError(t *testing.T) {
	transientCases := []struct {
		name string
		err  error
	}{
		{"net.Error", temporaryNetworkError{}},
		{"RebalanceInProgress", kafkago.RebalanceInProgress},
		{"IllegalGeneration", kafkago.IllegalGeneration},
		{"UnknownMemberId", kafkago.UnknownMemberId},
		{"BrokerNotAvailable", kafkago.BrokerNotAvailable},
		{"NotLeaderForPartition", kafkago.NotLeaderForPartition},
		{"GroupCoordinatorNotAvailable", kafkago.GroupCoordinatorNotAvailable},
		{"ECONNREFUSED", syscall.ECONNREFUSED},
		{"ECONNRESET", syscall.ECONNRESET},
		{"EPIPE", syscall.EPIPE},
		{"io.EOF", io.EOF},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF},
	}
	for _, tc := range transientCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := execution.PolicyFor(classifyBrokerError(tc.err)); got != execution.PolicyRetry {
				t.Errorf("classifyBrokerError(%s) policy = %q, want %q", tc.name, got, execution.PolicyRetry)
			}
		})
	}
	if got := execution.PolicyFor(classifyBrokerError(errors.New("invalid broker configuration"))); got != execution.PolicyNoRetry {
		t.Errorf("permanent error policy = %q, want %q", got, execution.PolicyNoRetry)
	}
}

func TestNewWriterUsesHashBalancerAndThreeAttempts(t *testing.T) {
	w := newWriter([]string{"localhost:9092"}, "execution.result.v1", &kafkago.Transport{})
	if _, ok := w.Balancer.(*kafkago.Hash); !ok {
		t.Fatalf("writer Balancer = %T, want *kafkago.Hash", w.Balancer)
	}
	if w.MaxAttempts != 3 {
		t.Fatalf("writer MaxAttempts = %d, want 3", w.MaxAttempts)
	}
	if w.BatchSize != 1 {
		t.Fatalf("writer BatchSize = %d, want 1", w.BatchSize)
	}
	if w.BatchTimeout != 10*time.Millisecond {
		t.Fatalf("writer BatchTimeout = %v, want 10ms", w.BatchTimeout)
	}
}

func TestRunRetriesCurrentRecordBeforeFetchingAnother(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{
		message: kafkago.Message{
			Topic:     "requests",
			Partition: 1,
			Offset:    7,
			Key:       []byte("exec-1"),
			Value:     []byte("request"),
		},
		cancel: cancel,
	}
	resultWriter := &fakeWriter{results: []error{temporaryNetworkError{}, nil}}
	quarantineWriter := &fakeWriter{}
	closer := &fakeIdleCloser{}
	transport := &Transport{
		reader:           reader,
		resultWriter:     resultWriter,
		quarantineWriter: quarantineWriter,
		quarantineCodec:  testQuarantineEncoder{},
		backoff:          time.Millisecond,
		connections:      closer,
	}
	services := validServices()
	consumer, err := NewConsumer(
		testDecoder{services},
		testRunner{services},
		testEncoder{services},
		transport,
		transport,
		transport,
		WithPublishRetry(3, time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}
	if err := transport.Run(ctx, consumer); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if reader.fetchCount != 1 {
		t.Errorf("FetchMessage calls = %d, want 1 (intake stopped once canceled)", reader.fetchCount)
	}
	if len(reader.commits) != 1 || reader.commits[0].Offset != 7 {
		t.Errorf("commits = %+v, want only request offset 7", reader.commits)
	}
	if len(resultWriter.messages) != 2 {
		t.Errorf("result publish attempts = %d, want 2", len(resultWriter.messages))
	}
	if got, want := services.events, []string{"decode", "run", "encode"}; !reflect.DeepEqual(got, want) {
		t.Errorf("processor events = %v, want %v (publish retry must not re-run sandbox)", got, want)
	}
}

type testQuarantineEncoder struct{}

func (testQuarantineEncoder) EncodeInvalid(_ context.Context, request Record, _ error) (Record, error) {
	return Record{Key: request.Key, Value: request.Value, Headers: request.Headers}, nil
}

func TestNewTransportRequiresTopicsAndCodec(t *testing.T) {
	valid := config.KafkaConfig{
		Brokers:         []string{"localhost:9092"},
		GroupID:         "engine",
		RequestTopic:    "requests",
		ResultTopic:     "results",
		QuarantineTopic: "quarantine",
		RetryBackoff:    time.Millisecond,
	}
	if _, err := NewTransport(valid, nil, nil, nil); err == nil {
		t.Fatal("NewTransport() accepted a nil quarantine codec")
	}
	valid.ResultTopic = ""
	if _, err := NewTransport(valid, testQuarantineEncoder{}, nil, nil); err == nil {
		t.Fatal("NewTransport() accepted a missing result topic")
	}
}

func TestTransportCloseClosesAllResources(t *testing.T) {
	closer := &fakeIdleCloser{}
	transport := &Transport{
		reader:           &fakeReader{},
		resultWriter:     &fakeWriter{},
		quarantineWriter: &fakeWriter{},
		connections:      closer,
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if closer.calls != 1 {
		t.Errorf("CloseIdleConnections calls = %d, want 1", closer.calls)
	}
}

type blockingRunner struct {
	started chan struct{}
	release chan struct{}
	result  execution.Result
}

func (r *blockingRunner) Run(ctx context.Context, _ execution.Job) (execution.Result, error) {
	close(r.started)
	select {
	case <-r.release:
		return r.result, nil
	case <-ctx.Done():
		return execution.Result{}, ctx.Err()
	}
}

func TestTransportRunDrainsActiveJobOnShutdownWithinTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{
		message: kafkago.Message{
			Topic:     "requests",
			Partition: 0,
			Offset:    1,
			Key:       []byte("sub-1"),
			Value:     []byte("request"),
		},
	}
	resultWriter := &fakeWriter{}
	transport := &Transport{
		reader:           reader,
		resultWriter:     resultWriter,
		quarantineWriter: &fakeWriter{},
		quarantineCodec:  testQuarantineEncoder{},
		backoff:          time.Millisecond,
		shutdownTimeout:  500 * time.Millisecond,
		connections:      &fakeIdleCloser{},
	}

	services := validServices()
	runner := &blockingRunner{
		started: make(chan struct{}),
		release: make(chan struct{}),
		result:  services.runResult,
	}
	consumer, err := NewConsumer(
		testDecoder{services},
		runner,
		testEncoder{services},
		transport,
		transport,
		transport,
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- transport.Run(ctx, consumer)
	}()

	<-runner.started
	// Cancel intake while job is active; runner should still finish, publish, and commit.
	cancel()
	time.Sleep(15 * time.Millisecond)
	close(runner.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Transport.Run() did not exit after draining active job")
	}

	if len(resultWriter.messages) != 1 {
		t.Errorf("published results = %d, want 1", len(resultWriter.messages))
	}
	if len(reader.commits) != 1 {
		t.Errorf("commits = %d, want 1", len(reader.commits))
	}
	if reader.fetchCount != 1 {
		t.Errorf("FetchMessage calls = %d, want 1 (intake stopped before second fetch)", reader.fetchCount)
	}
}

func TestTransportRunCancelsActiveJobWhenDrainTimeoutExpires(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{
		message: kafkago.Message{
			Topic:     "requests",
			Partition: 0,
			Offset:    1,
			Key:       []byte("sub-1"),
			Value:     []byte("request"),
		},
	}
	resultWriter := &fakeWriter{}
	transport := &Transport{
		reader:           reader,
		resultWriter:     resultWriter,
		quarantineWriter: &fakeWriter{},
		quarantineCodec:  testQuarantineEncoder{},
		backoff:          time.Millisecond,
		shutdownTimeout:  30 * time.Millisecond,
		connections:      &fakeIdleCloser{},
	}

	services := validServices()
	runner := &blockingRunner{
		started: make(chan struct{}),
		release: make(chan struct{}),
		result:  services.runResult,
	}
	consumer, err := NewConsumer(
		testDecoder{services},
		runner,
		testEncoder{services},
		transport,
		transport,
		transport,
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- transport.Run(ctx, consumer)
	}()

	<-runner.started
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Transport.Run() did not exit when shutdown drain timeout expired")
	}

	if len(resultWriter.messages) != 0 {
		t.Errorf("published results = %d, want 0", len(resultWriter.messages))
	}
	if len(reader.commits) != 0 {
		t.Errorf("commits = %d, want 0", len(reader.commits))
	}
}

type multiMessageReader struct {
	mu       sync.Mutex
	messages []kafkago.Message
	idx      int
	commits  []kafkago.Message
	onCommit func(kafkago.Message)
}

func (r *multiMessageReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if r.idx < len(r.messages) {
		msg := r.messages[r.idx]
		r.idx++
		r.mu.Unlock()
		return msg, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *multiMessageReader) CommitMessages(_ context.Context, messages ...kafkago.Message) error {
	r.mu.Lock()
	r.commits = append(r.commits, messages...)
	cb := r.onCommit
	r.mu.Unlock()
	if cb != nil {
		for _, m := range messages {
			cb(m)
		}
	}
	return nil
}

func (*multiMessageReader) Close() error { return nil }

type concurrentDecoder struct{}

func (concurrentDecoder) DecodeRequest(_ context.Context, r Record) (execution.Job, error) {
	id := string(r.Key)
	return execution.Job{ExecutionID: "exec-" + id, SubmissionID: "sub-" + id, Runtime: "go"}, nil
}

type concurrentEncoder struct{}

func (concurrentEncoder) EncodeResult(_ context.Context, _ Record, res execution.Result) (Record, error) {
	return Record{Key: []byte(res.SubmissionID), Value: []byte("ok")}, nil
}

type controlledRunner struct {
	active    atomic.Int32
	maxActive atomic.Int32
	gates     map[string]chan struct{}
	started   map[string]chan struct{}
}

func (r *controlledRunner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	cur := r.active.Add(1)
	for {
		prev := r.maxActive.Load()
		if cur <= prev || r.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer r.active.Add(-1)

	if ch, ok := r.started[job.SubmissionID]; ok {
		close(ch)
	}
	if gate, ok := r.gates[job.SubmissionID]; ok {
		select {
		case <-gate:
		case <-ctx.Done():
			return execution.Result{}, ctx.Err()
		}
	}
	return execution.Result{
		ExecutionID:  job.ExecutionID,
		SubmissionID: job.SubmissionID,
		Runner:       "controlled",
		Runtime:      job.Runtime,
		Outcome:      execution.OutcomeSucceeded,
		Status:       execution.StatusPassed,
	}, nil
}

func TestTransportConcurrentWorkerPoolAndOrderedWatermarkCommits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Three records on partition 0 (offsets 10, 11, 12) plus one on partition 1 (offset 5).
	// Offsets 11 and 12 complete BEFORE offset 10 -> partition 0 MUST NOT commit until
	// offset 10 finishes, and then MUST commit offset 12 monotonically (never out of order!).
	msgs := []kafkago.Message{
		{Topic: "execution.requested.v1", Partition: 0, Offset: 10, Key: []byte("p0-10"), Value: []byte("10")},
		{Topic: "execution.requested.v1", Partition: 0, Offset: 11, Key: []byte("p0-11"), Value: []byte("11")},
		{Topic: "execution.requested.v1", Partition: 0, Offset: 12, Key: []byte("p0-12"), Value: []byte("12")},
		{Topic: "execution.requested.v1", Partition: 1, Offset: 5, Key: []byte("p1-5"), Value: []byte("5")},
	}

	var p0Committed, p1Committed atomic.Bool
	reader := &multiMessageReader{
		messages: msgs,
		onCommit: func(m kafkago.Message) {
			if m.Partition == 0 && m.Offset == 12 {
				p0Committed.Store(true)
			}
			if m.Partition == 1 && m.Offset == 5 {
				p1Committed.Store(true)
			}
			if p0Committed.Load() && p1Committed.Load() {
				cancel()
			}
		},
	}

	gate10 := make(chan struct{})
	gate11 := make(chan struct{})
	gate12 := make(chan struct{})
	gateP1 := make(chan struct{})
	runner := &controlledRunner{
		gates: map[string]chan struct{}{
			"sub-p0-10": gate10,
			"sub-p0-11": gate11,
			"sub-p0-12": gate12,
			"sub-p1-5":  gateP1,
		},
		started: map[string]chan struct{}{
			"sub-p0-10": make(chan struct{}),
			"sub-p0-11": make(chan struct{}),
			"sub-p0-12": make(chan struct{}),
			"sub-p1-5":  make(chan struct{}),
		},
	}

	resultWriter := &fakeWriter{}
	transport := &Transport{
		reader:            reader,
		resultWriter:      resultWriter,
		quarantineWriter:  &fakeWriter{},
		quarantineCodec:   testQuarantineEncoder{},
		backoff:           time.Millisecond,
		shutdownTimeout:   time.Second,
		maxConcurrentJobs: 4,
		connections:       &fakeIdleCloser{},
	}

	consumer, err := NewConsumer(
		concurrentDecoder{},
		runner,
		concurrentEncoder{},
		transport,
		transport,
		transport,
		WithPublishRetry(1, time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- transport.Run(ctx, consumer)
	}()

	// Wait until all 4 jobs are executing concurrently!
	for name, ch := range runner.started {
		select {
		case <-ch:
		case <-time.After(time.Second):
			t.Fatalf("job %s did not start concurrently", name)
		}
	}
	if got := runner.maxActive.Load(); got != 4 {
		t.Fatalf("max concurrent active jobs = %d, want 4", got)
	}

	// Finish offsets 12 and 11 on partition 0 FIRST, while offset 10 is still running.
	close(gate12)
	close(gate11)
	close(gateP1)

	// Wait briefly for p1-5 to commit and confirm partition 0 has NOT committed out of order!
	deadline := time.Now().Add(time.Second)
	for !p1Committed.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !p1Committed.Load() {
		t.Fatal("partition 1 offset 5 did not commit independently while partition 0 was blocked")
	}

	reader.mu.Lock()
	for _, c := range reader.commits {
		if c.Partition == 0 {
			reader.mu.Unlock()
			t.Fatalf("partition 0 committed offset %d out of order while offset 10 was still in flight!", c.Offset)
		}
	}
	reader.mu.Unlock()

	// Now unblock offset 10 -> watermark MUST advance cleanly to offset 12!
	close(gate10)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Transport.Run() did not finish after unblocking offset 10")
	}

	reader.mu.Lock()
	defer reader.mu.Unlock()
	var p0Offsets []int64
	for _, c := range reader.commits {
		if c.Partition == 0 {
			p0Offsets = append(p0Offsets, c.Offset)
		}
	}
	if len(p0Offsets) == 0 || p0Offsets[len(p0Offsets)-1] != 12 {
		t.Fatalf("partition 0 committed offsets = %v, want final watermark 12", p0Offsets)
	}
	for i := 1; i < len(p0Offsets); i++ {
		if p0Offsets[i] <= p0Offsets[i-1] {
			t.Fatalf("partition 0 commits were not strictly monotonic: %v", p0Offsets)
		}
	}
}

func TestBuildTLSConfigAndSASLMechanisms(t *testing.T) {
	// Disabled TLS returns nil.
	tlsCfg, err := BuildTLSConfig(config.KafkaTLSConfig{})
	if err != nil || tlsCfg != nil {
		t.Fatalf("disabled TLS = (%v, %v), want (nil, nil)", tlsCfg, err)
	}

	// Generate a self-signed PEM cert for CA file test.
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}

	tlsCfg, err = BuildTLSConfig(config.KafkaTLSConfig{Enabled: true, CAFile: caPath})
	if err != nil {
		t.Fatalf("BuildTLSConfig(valid CA) error = %v", err)
	}
	if tlsCfg == nil || tlsCfg.RootCAs == nil {
		t.Fatalf("expected non-nil TLS config with RootCAs")
	}

	for _, mech := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		m, err := BuildSASLMechanism(config.KafkaSASLConfig{
			Mechanism: mech,
			Username:  "user",
			Password:  "pass",
		})
		if err != nil || m == nil {
			t.Fatalf("BuildSASLMechanism(%s) = (%v, %v)", mech, m, err)
		}
	}
}

func TestTransportReadyProbesBrokersConcurrentlyAndIgnoresBlackholedBroker(t *testing.T) {
	tr := &Transport{
		brokers: []string{"blackhole-0:9092", "healthy-1:9092", "blackhole-2:9092"},
		probeBrokerFn: func(ctx context.Context, broker string) error {
			if broker == "healthy-1:9092" {
				time.Sleep(10 * time.Millisecond)
				return nil
			}
			// Simulate blackholed broker hanging until context expires.
			<-ctx.Done()
			return ctx.Err()
		},
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tr.Ready(ctx); err != nil {
		t.Fatalf("Ready() error = %v, want nil when at least one broker is healthy", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Ready() took %v, expected concurrent fast-path < 500ms", elapsed)
	}

	// All brokers failing must return an error.
	trDown := &Transport{
		brokers: []string{"down-0:9092", "down-1:9092"},
		probeBrokerFn: func(context.Context, string) error {
			return syscall.ECONNREFUSED
		},
	}
	if err := trDown.Ready(context.Background()); err == nil {
		t.Fatal("Ready() succeeded when all brokers were unreachable")
	}
}

func TestPartitionWatermarkTrackerResetsOnNonMonotonicOffsetAndCapsWindow(t *testing.T) {
	tracker := newPartitionWatermarkTracker(2)

	// Register offset 11 then non-monotonic offset 10 (rebalance redelivery).
	ep11, ctx11, err := tracker.Register(context.Background(), Record{Partition: 0, Offset: 11})
	if err != nil {
		t.Fatalf("Register(11) error = %v", err)
	}
	ep10, ctx10, err := tracker.Register(context.Background(), Record{Partition: 0, Offset: 10})
	if err != nil {
		t.Fatalf("Register(10) error = %v", err)
	}
	if ep10 == ep11 {
		t.Fatalf("expected new epoch on non-monotonic offset regression, got same epoch %d", ep10)
	}
	select {
	case <-ctx11.Done():
	default:
		t.Fatal("expected old epoch context for offset 11 to be canceled on regression")
	}
	if ctx10.Err() != nil {
		t.Fatalf("expected new epoch context for offset 10 to be live, got %v", ctx10.Err())
	}

	// Stale commit from old epoch 11 MUST return errPartitionRevoked and MUST NOT prune unfinished offset 10!
	var committed []int64
	commitFn := func(_ context.Context, r Record) error {
		committed = append(committed, r.Offset)
		return nil
	}
	if err := tracker.Commit(context.Background(), Record{Partition: 0, Offset: 11}, ep11, commitFn); !errors.Is(err, errPartitionRevoked) {
		t.Fatalf("stale Commit(11) error = %v, want errPartitionRevoked", err)
	}
	if len(committed) != 0 || tracker.pendingCount(0) != 1 {
		t.Fatalf("stale commit corrupted tracker: committed=%v pending=%d", committed, tracker.pendingCount(0))
	}

	// Register offset 11 in the new epoch -> window is now full (maxPending == 2).
	if _, _, err := tracker.Register(context.Background(), Record{Partition: 0, Offset: 11}); err != nil {
		t.Fatalf("Register(11 new epoch) error = %v", err)
	}

	// Third register MUST block with backpressure until offset 10 commits!
	reg3Done := make(chan error, 1)
	go func() {
		_, _, err := tracker.Register(context.Background(), Record{Partition: 0, Offset: 12})
		reg3Done <- err
	}()
	select {
	case err := <-reg3Done:
		t.Fatalf("Register(12) bypassed per-partition window cap (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Committing offset 10 frees a slot and unblocks Register(12).
	if err := tracker.Commit(context.Background(), Record{Partition: 0, Offset: 10}, ep10, commitFn); err != nil {
		t.Fatalf("Commit(10) error = %v", err)
	}
	select {
	case err := <-reg3Done:
		if err != nil {
			t.Fatalf("Register(12) error after commit = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Register(12) did not unblock after offset 10 committed")
	}
	if !reflect.DeepEqual(committed, []int64{10}) {
		t.Fatalf("committed = %v, want [10]", committed)
	}

	// Rebalance broker error during Commit MUST reset partition and return errPartitionRevoked.
	if err := tracker.Commit(context.Background(), Record{Partition: 0, Offset: 11}, ep10, func(context.Context, Record) error {
		return classifyBrokerError(kafkago.RebalanceInProgress)
	}); !errors.Is(err, errPartitionRevoked) {
		t.Fatalf("rebalance Commit error = %v, want errPartitionRevoked", err)
	}
	if tracker.pendingCount(0) != 0 {
		t.Fatalf("pendingCount after rebalance reset = %d, want 0", tracker.pendingCount(0))
	}
}

func TestTransportRunBoundsTransientRetriesAndRoutesToTransientExhaustedDLQ(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{
		message: kafkago.Message{
			Topic:     "execution.requested.v1",
			Partition: 0,
			Offset:    42,
			Key:       []byte("sub-exhaust-1"),
			Value:     []byte("request"),
		},
		cancel: cancel,
	}
	resultWriter := &fakeWriter{}
	quarantineWriter := &fakeWriter{}
	var capturedCause error
	qCodec := captureQuarantineEncoder{onEncode: func(cause error) { capturedCause = cause }}

	transport := &Transport{
		reader:               reader,
		resultWriter:         resultWriter,
		quarantineWriter:     quarantineWriter,
		quarantineCodec:      qCodec,
		backoff:              time.Millisecond,
		maxTransientAttempts: 3,
		connections:          &fakeIdleCloser{},
	}

	services := validServices()
	var runAttempts atomic.Int32
	alwaysTransientRunner := funcRunner(func(context.Context, execution.Job) (execution.Result, error) {
		runAttempts.Add(1)
		return execution.Result{}, failure(execution.FailureTransientPlatform, errors.New("temporary sandbox saturation"))
	})

	consumer, err := NewConsumer(
		testDecoder{services},
		alwaysTransientRunner,
		testEncoder{services},
		transport,
		transport,
		transport,
		WithPublishRetry(1, time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	if err := transport.Run(ctx, consumer); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if got := runAttempts.Load(); got != 3 {
		t.Fatalf("runner attempts = %d, want exactly 3 (bounded retries)", got)
	}
	if len(quarantineWriter.messages) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(quarantineWriter.messages))
	}
	if class, ok := execution.FailureClassOf(capturedCause); !ok || class != execution.FailureTransientExhausted {
		t.Fatalf("DLQ failure class = (%q, %v), want %q", class, ok, execution.FailureTransientExhausted)
	}
	if len(resultWriter.messages) != 1 {
		t.Fatalf("terminal SYSTEM_ERROR result messages = %d, want 1", len(resultWriter.messages))
	}
	if services.encodedResult.Status != execution.StatusSystemError {
		t.Fatalf("terminal result status = %q, want SYSTEM_ERROR", services.encodedResult.Status)
	}
	if len(reader.commits) != 1 || reader.commits[0].Offset != 42 {
		t.Fatalf("commits = %+v, want offset 42 committed after exhaustion", reader.commits)
	}
}

type captureQuarantineEncoder struct {
	onEncode func(error)
}

func (c captureQuarantineEncoder) EncodeInvalid(_ context.Context, request Record, cause error) (Record, error) {
	if c.onEncode != nil {
		c.onEncode(cause)
	}
	return Record{Key: request.Key, Value: request.Value, Headers: request.Headers}, nil
}

type funcRunner func(context.Context, execution.Job) (execution.Result, error)

func (f funcRunner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	return f(ctx, job)
}

type fakeGroupGeneration struct {
	id          int32
	assignments map[string][]kafkago.PartitionAssignment
	genCtx      context.Context
	cancelGen   context.CancelFunc

	mu      sync.Mutex
	commits []struct {
		topic     string
		partition int
		offset    int64
	}
	onCommit func(topic string, partition int, offset int64)
}

func (g *fakeGroupGeneration) ID() int32 { return g.id }
func (g *fakeGroupGeneration) Assignments() map[string][]kafkago.PartitionAssignment {
	return g.assignments
}
func (g *fakeGroupGeneration) CommitOffset(_ context.Context, topic string, partition int, offset int64) error {
	if g.genCtx.Err() != nil {
		return kafkago.ErrGenerationEnded
	}
	g.mu.Lock()
	g.commits = append(g.commits, struct {
		topic     string
		partition int
		offset    int64
	}{topic: topic, partition: partition, offset: offset})
	cb := g.onCommit
	g.mu.Unlock()
	if cb != nil {
		cb(topic, partition, offset)
	}
	return nil
}
func (g *fakeGroupGeneration) Start(fn func(context.Context)) {
	go fn(g.genCtx)
}

type fakeConsumerGroup struct {
	mu   sync.Mutex
	gens []groupGeneration
	idx  int
}

func (cg *fakeConsumerGroup) Next(ctx context.Context) (groupGeneration, error) {
	cg.mu.Lock()
	if cg.idx < len(cg.gens) {
		g := cg.gens[cg.idx]
		cg.idx++
		cg.mu.Unlock()
		return g, nil
	}
	cg.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*fakeConsumerGroup) Close() error { return nil }

type fakePartitionReader struct {
	mu          sync.Mutex
	messages    []kafkago.Message
	idx         int
	startOffset int64
}

func (r *fakePartitionReader) SetOffset(offset int64) error {
	r.mu.Lock()
	r.startOffset = offset
	r.mu.Unlock()
	return nil
}
func (r *fakePartitionReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if r.idx < len(r.messages) {
		m := r.messages[r.idx]
		r.idx++
		r.mu.Unlock()
		return m, nil
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}
func (*fakePartitionReader) Close() error { return nil }

func TestTransportConsumerGroupRebalanceEvictsRevokedGeneration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gen1Ctx, cancelGen1 := context.WithCancel(context.Background())
	gen2Ctx, cancelGen2 := context.WithCancel(context.Background())
	defer cancelGen1()
	defer cancelGen2()

	gen1Started := make(chan struct{})
	gen2Committed := make(chan struct{})

	gen1 := &fakeGroupGeneration{
		id: 1,
		assignments: map[string][]kafkago.PartitionAssignment{
			"execution.requested.v1": {{ID: 0, Offset: 100}},
		},
		genCtx:    gen1Ctx,
		cancelGen: cancelGen1,
	}
	gen2 := &fakeGroupGeneration{
		id: 2,
		assignments: map[string][]kafkago.PartitionAssignment{
			"execution.requested.v1": {{ID: 0, Offset: 100}},
		},
		genCtx:    gen2Ctx,
		cancelGen: cancelGen2,
		onCommit: func(_ string, partition int, offset int64) {
			if partition == 0 && offset == 100 {
				close(gen2Committed)
				cancel()
			}
		},
	}

	var readerCall atomic.Int32
	pr1 := &fakePartitionReader{
		messages: []kafkago.Message{{Topic: "execution.requested.v1", Partition: 0, Offset: 100, Key: []byte("gen1-rec"), Value: []byte("v")}},
	}
	pr2 := &fakePartitionReader{
		messages: []kafkago.Message{{Topic: "execution.requested.v1", Partition: 0, Offset: 100, Key: []byte("gen2-rec"), Value: []byte("v")}},
	}

	resultWriter := &fakeWriter{}
	transport := &Transport{
		groupFactory: func() (consumerGroupSource, error) {
			return &fakeConsumerGroup{gens: []groupGeneration{gen1, gen2}}, nil
		},
		partitionReaderFactory: func(string, int) partitionMessageReader {
			if readerCall.Add(1) == 1 {
				return pr1
			}
			return pr2
		},
		resultWriter:      resultWriter,
		quarantineWriter:  &fakeWriter{},
		quarantineCodec:   testQuarantineEncoder{},
		backoff:           time.Millisecond,
		shutdownTimeout:   time.Second,
		maxConcurrentJobs: 2,
		connections:       &fakeIdleCloser{},
	}

	runner := funcRunner(func(rCtx context.Context, job execution.Job) (execution.Result, error) {
		if job.SubmissionID == "sub-gen1-rec" {
			close(gen1Started)
			// Simulate job still running when Generation 1 is revoked!
			<-rCtx.Done()
			return execution.Result{}, rCtx.Err()
		}
		return execution.Result{
			ExecutionID:  job.ExecutionID,
			SubmissionID: job.SubmissionID,
			Runner:       "test",
			Runtime:      job.Runtime,
			Outcome:      execution.OutcomeSucceeded,
			Status:       execution.StatusPassed,
		}, nil
	})

	consumer, err := NewConsumer(concurrentDecoder{}, runner, concurrentEncoder{}, transport, transport, transport)
	if err != nil {
		t.Fatalf("NewConsumer() error = %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- transport.Run(ctx, consumer)
	}()

	// Wait for Generation 1 job to start, then trigger a rebalance (end Generation 1).
	select {
	case <-gen1Started:
	case <-time.After(time.Second):
		t.Fatal("generation 1 worker never started")
	}
	cancelGen1()

	// Generation 2 MUST pick up cleanly, process offset 100, and commit ONLY under Generation 2.
	select {
	case <-gen2Committed:
	case <-time.After(2 * time.Second):
		t.Fatal("generation 2 never committed after rebalance")
	}
	cancelGen2()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Transport.Run() did not exit cleanly")
	}

	gen1.mu.Lock()
	gen1Commits := len(gen1.commits)
	gen1.mu.Unlock()
	if gen1Commits != 0 {
		t.Fatalf("revoked generation 1 committed %d offsets, want 0", gen1Commits)
	}
	gen2.mu.Lock()
	gen2Commits := len(gen2.commits)
	gen2.mu.Unlock()
	if gen2Commits != 1 {
		t.Fatalf("active generation 2 committed %d offsets, want 1", gen2Commits)
	}
}
