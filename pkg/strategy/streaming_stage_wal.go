package strategy

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/ingestr/internal/config"
	"github.com/bruin-data/ingestr/pkg/destination"
	"github.com/bruin-data/ingestr/pkg/source"
	"github.com/bruin-data/ingestr/pkg/transformer"
	"github.com/google/uuid"
)

const stagedWALChannelBuffer = 4

type stagedWALWriter struct {
	st    *streamTableState
	ch    chan source.RecordBatchResult
	rows  int64
	bytes uint64
}

// stagedWALSession keeps one long-lived WriteParallel goroutine open per table
// during finite batch catch-up so WAL decoding overlaps with compression,
// upload, and staging loads. A single barrier flush closes every writer and
// merges each staged table once.
type stagedWALSession struct {
	ctx           context.Context
	cancel        context.CancelFunc
	stopLease     func()
	loadTimestamp time.Time
	runID         string

	writers  map[*streamTableState]*stagedWALWriter
	wg       sync.WaitGroup
	errOnce  sync.Once
	firstErr error
	failedCh chan struct{}
}

func newStagedWALSession(ctx context.Context) *stagedWALSession {
	sessionCtx, cancel := context.WithCancel(ctx)
	stopLease := func() {}
	if guard := source.ConnectorLeaseGuardFromContext(ctx); guard != nil {
		done := make(chan struct{})
		var once sync.Once
		stopLease = func() { once.Do(func() { close(done) }) }
		go func() {
			select {
			case <-guard.Done():
				cancel()
			case <-sessionCtx.Done():
			case <-done:
			}
		}()
	}
	return &stagedWALSession{
		ctx:           sessionCtx,
		cancel:        cancel,
		stopLease:     stopLease,
		loadTimestamp: time.Now().UTC().Truncate(time.Microsecond),
		runID:         strings.ReplaceAll(uuid.NewString(), "-", ""),
		writers:       make(map[*streamTableState]*stagedWALWriter),
		failedCh:      make(chan struct{}),
	}
}

func (s *stagedWALSession) fail(err error) {
	s.errOnce.Do(func() {
		s.firstErr = err
		close(s.failedCh)
		s.cancel()
	})
}

func (l *flushLoop) stagedWALFailed() <-chan struct{} {
	if l.stagedWAL == nil {
		return nil
	}
	return l.stagedWAL.failedCh
}

// stageWithoutMerge feeds one batch catch-up page into a long-lived per-table
// staging writer. The publishing flush that follows the barrier closes every
// writer and merges each staged table once.
func (l *flushLoop) stageWithoutMerge(ctx context.Context, res source.RecordBatchResult) error {
	if res.CommitToken != nil {
		l.buffer(source.RecordBatchResult{CommitToken: res.CommitToken})
	}
	if res.Batch == nil {
		return nil
	}
	if res.Batch.NumRows() == 0 {
		res.Batch.Release()
		return nil
	}
	st, ok := l.tableState(res.TableName)
	if !ok {
		config.Debug("[STREAM] Dropping staged batch for unknown table %q (%d rows)", res.TableName, res.Batch.NumRows())
		res.Batch.Release()
		return nil
	}
	if st.stagingTable == "" {
		l.buffer(source.RecordBatchResult{TableName: res.TableName, Batch: res.Batch})
		if l.buffered == 0 {
			return nil
		}
		l.stagingOnly = true
		defer func() { l.stagingOnly = false }()
		return l.flush(ctx)
	}
	if err := connectorLeaseLoss(ctx); err != nil {
		res.Batch.Release()
		l.abortStagedWAL()
		return err
	}

	if l.stagedWAL == nil {
		l.stagedWAL = newStagedWALSession(ctx)
	}
	session := l.stagedWAL
	select {
	case <-session.ctx.Done():
		res.Batch.Release()
		return l.closeCanceledStagedWAL(ctx, session)
	default:
	}

	writer := session.writers[st]
	if writer == nil {
		if st.stagingDeferred {
			if err := l.prepareDeferredStaging(ctx, st); err != nil {
				res.Batch.Release()
				l.abortStagedWAL()
				return err
			}
		}
		writer = l.startStagedWALWriter(session, res.TableName, st)
		session.writers[st] = writer
	}

	st.stagedUnmerged = true
	rows := res.Batch.NumRows()
	select {
	case writer.ch <- source.RecordBatchResult{Batch: res.Batch}:
		writer.rows += rows
		return nil
	case <-session.ctx.Done():
		res.Batch.Release()
		return l.closeCanceledStagedWAL(ctx, session)
	}
}

func (l *flushLoop) startStagedWALWriter(session *stagedWALSession, tableName string, st *streamTableState) *stagedWALWriter {
	displayName := tableName
	if displayName == "" {
		displayName = st.destTable
	}
	writer := &stagedWALWriter{
		st: st,
		ch: make(chan source.RecordBatchResult, stagedWALChannelBuffer),
	}
	writeOpts := destination.WriteOptions{
		Table:            st.stagingTable,
		Schema:           st.schema,
		Parallelism:      l.cfg.EffectiveDestinationParallelism(),
		StagingTable:     true,
		StagingBucket:    l.cfg.StagingBucket,
		LoaderFileSize:   l.cfg.LoaderFileSize,
		LoaderFileFormat: l.cfg.LoaderFileFormat,
	}
	records := (<-chan source.RecordBatchResult)(writer.ch)
	if col, ok := loadTimestampColumn(st.schema); ok {
		records = transformer.Wrap(records, transformer.NewLoadTimestamp(col, session.loadTimestamp))
	}
	if col, ok := runIDColumn(st.schema); ok {
		records = transformer.Wrap(records, transformer.NewRunID(col, session.runID))
	}
	records = countRecordBatchBytes(records, &writer.bytes)
	chunkTiming := l.chunkTiming

	session.wg.Add(1)
	go func() {
		defer session.wg.Done()
		loadStart := time.Now()
		err := l.dest.WriteParallel(session.ctx, records, writeOpts)
		if chunkTiming != nil {
			chunkTiming.LoadNanos.Add(int64(time.Since(loadStart)))
		}
		if err != nil {
			session.fail(fmt.Errorf("streaming flush: failed to stage WAL for table %s: %w", displayName, err))
		}
		drainAndRelease(records)
	}()
	return writer
}

func (l *flushLoop) closeCanceledStagedWAL(ctx context.Context, session *stagedWALSession) error {
	if err := l.closeStagedWAL(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return session.ctx.Err()
}

func (l *flushLoop) closeStagedWAL(ctx context.Context) error {
	session := l.stagedWAL
	if session == nil {
		return nil
	}
	l.stagedWAL = nil
	for _, writer := range session.writers {
		close(writer.ch)
	}
	session.wg.Wait()
	session.cancel()
	session.stopLease()
	if session.firstErr != nil {
		return session.firstErr
	}
	if err := connectorLeaseLoss(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, writer := range session.writers {
		writer.st.stagedRows += writer.rows
		writer.st.stagedBytes += writer.bytes
	}
	return nil
}

func (l *flushLoop) abortStagedWAL() {
	session := l.stagedWAL
	if session == nil {
		return
	}
	l.stagedWAL = nil
	session.cancel()
	for _, writer := range session.writers {
		close(writer.ch)
	}
	session.wg.Wait()
	session.stopLease()
}
