package strategy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/bruin-data/ingestr/internal/config"
	"github.com/bruin-data/ingestr/pkg/destination"
	"github.com/bruin-data/ingestr/pkg/schema"
	"github.com/bruin-data/ingestr/pkg/source"
	"github.com/stretchr/testify/require"
)

type snapshotChunkTestDestination struct {
	*chunkedAdapterDestination
	write    func(context.Context, <-chan source.RecordBatchResult, destination.WriteOptions) error
	merge    func(context.Context, destination.MergeOptions) error
	truncate func(context.Context, string, string) error
}

func (d *snapshotChunkTestDestination) WriteParallel(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
	if d.write != nil {
		return d.write(ctx, records, opts)
	}
	return d.chunkedAdapterDestination.WriteParallel(ctx, records, opts)
}

func (d *snapshotChunkTestDestination) MergeTable(ctx context.Context, opts destination.MergeOptions) error {
	if d.merge != nil {
		return d.merge(ctx, opts)
	}
	return d.fakeDestination.MergeTable(ctx, opts)
}

func (d *snapshotChunkTestDestination) TruncateCDCTableIfIncarnation(ctx context.Context, table, expected string) error {
	if d.truncate != nil {
		return d.truncate(ctx, table, expected)
	}
	return d.cdcStateDestination.TruncateCDCTableIfIncarnation(ctx, table, expected)
}

func snapshotChunkTestLoop(t *testing.T) (*flushLoop, *snapshotChunkTestDestination, *CDCStateManager, *fakeCommitter) {
	t.Helper()
	dest := &snapshotChunkTestDestination{chunkedAdapterDestination: &chunkedAdapterDestination{newCDCStateDestination()}}
	manager, err := NewCDCStateManager(dest, "snapshot-chunk", "raw.items", "")
	require.NoError(t, err)
	require.NoError(t, manager.RegisterTable(t.Context(), "public.items", "raw.items"))
	require.NoError(t, manager.BeginRun(t.Context(), false))
	require.NoError(t, manager.Persist(t.Context(), source.CDCStateCommitToken{SnapshotPositions: map[string]string{"public.items": "00000000/00000010"}}))
	st := mergeTableState("raw.items")
	st.isCDC = true
	st.schema.Columns = append(st.schema.Columns,
		schema.Column{Name: destination.CDCLSNColumn, DataType: schema.TypeString},
		schema.Column{Name: destination.CDCDeletedColumn, DataType: schema.TypeBoolean},
	)
	committer := &fakeCommitter{}
	cfg := config.DefaultConfig()
	cfg.CDCDeleteBehavior = config.CDCDeleteHard
	loop := newFlushLoop(dest, cfg, StreamingOptions{
		Strategy: config.StrategyMerge, StateManager: manager, Committer: committer,
		FlushInterval: time.Hour, FlushRecords: 1_000_000,
	}, map[string]*streamTableState{"public.items": st})
	return loop, dest, manager, committer
}

func snapshotChunkTestBatch(mem memory.Allocator, id int64) arrow.RecordBatch {
	builder := array.NewInt64Builder(mem)
	defer builder.Release()
	builder.Append(id)
	ids := builder.NewArray()
	defer ids.Release()
	return array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil), []arrow.Array{ids}, 1)
}

func snapshotChunkTestRecords(t *testing.T, mem *memory.CheckedAllocator, orderedIntegerKeys bool) <-chan source.RecordBatchResult {
	t.Helper()
	chunk := &source.CDCSnapshotChunk{After: []string{"1"}, Last: []string{"3"}, OrderedIntegerKeys: orderedIntegerKeys}
	records := make(chan source.RecordBatchResult, 6)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: chunk}
	for _, id := range []int64{2, 3} {
		records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, id)}
	}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: chunk}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 999)}
	records <- source.RecordBatchResult{CDCFlush: true, CommitToken: source.CDCStateCommitToken{Position: "00000000/00000020", SourceCommitToken: "chunk-1"}}
	close(records)
	t.Cleanup(func() {
		drainAndRelease(records)
		mem.AssertSize(t, 0)
	})
	return records
}

func TestStreamingSnapshotChunkMergesBeforeWALAndAcknowledgment(t *testing.T) {
	for _, orderedIntegerKeys := range []bool{true, false} {
		t.Run(fmt.Sprint(orderedIntegerKeys), func(t *testing.T) {
			loop, dest, manager, committer := snapshotChunkTestLoop(t)
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			records := snapshotChunkTestRecords(t, mem, orderedIntegerKeys)
			var loaded [][]int64
			dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
				var ids []int64
				for result := range records {
					ids = append(ids, result.Batch.Column(0).(*array.Int64).Int64Values()...)
					result.Batch.Release()
				}
				loaded = append(loaded, ids)
				empty := make(chan source.RecordBatchResult)
				close(empty)
				return dest.chunkedAdapterDestination.WriteParallel(ctx, empty, opts)
			}
			dest.merge = func(ctx context.Context, opts destination.MergeOptions) error {
				if len(committer.committed()) > 0 {
					return errors.New("source acknowledged before both merges completed")
				}
				if len(dest.mergeCalls) == 1 && len(dest.truncateCalls) != 1 {
					return errors.New("snapshot staging was not cleared before WAL")
				}
				return dest.fakeDestination.MergeTable(ctx, opts)
			}
			loop.opts.Committer = chunkedCommitFunc(func(ctx context.Context, token any) error {
				if len(dest.mergeCalls) != 2 || len(dest.truncateCalls) != 2 {
					return errors.New("source acknowledged before snapshot and WAL were durable")
				}
				position, err := manager.ResumePosition(ctx, "public.items")
				if err != nil || position != "00000000/00000020" {
					return errors.New("source acknowledged before destination checkpoint")
				}
				return committer.CommitStream(ctx, token)
			})
			require.NoError(t, loop.run(t.Context(), records))
			require.Equal(t, [][]int64{{2, 3}, {999}}, loaded)
			require.Len(t, dest.mergeCalls, 2)
			snapshot, wal := dest.mergeCalls[0], dest.mergeCalls[1]
			require.True(t, snapshot.CDCSnapshot)
			require.False(t, snapshot.CDCHardDelete)
			if orderedIntegerKeys {
				require.Equal(t, &destination.CDCSnapshotRange{After: []string{"1"}, Last: []string{"3"}}, snapshot.CDCSnapshotRange)
			} else {
				require.Nil(t, snapshot.CDCSnapshotRange)
			}
			require.False(t, wal.CDCSnapshot)
			require.Nil(t, wal.CDCSnapshotRange)
			require.True(t, wal.CDCHardDelete)
			require.Equal(t, "incarnation:raw.items", snapshot.CDCExpectedIncarnation)
			require.Equal(t, snapshot.CDCExpectedIncarnation, wal.CDCExpectedIncarnation)
			require.Len(t, committer.committed(), 1)
			require.Zero(t, loop.tables["public.items"].snapshotRows)
			mem.AssertSize(t, 0)
		})
	}
}

func TestStreamingSnapshotChunkFailuresDoNotAcknowledge(t *testing.T) {
	for _, failure := range []string{"snapshot load", "snapshot merge", "WAL load", "WAL merge"} {
		t.Run(failure, func(t *testing.T) {
			loop, dest, manager, committer := snapshotChunkTestLoop(t)
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			records := snapshotChunkTestRecords(t, mem, true)
			injected := errors.New(failure + " failed")
			writes, merges := 0, 0
			dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
				writes++
				if failure == "snapshot load" && writes == 1 || failure == "WAL load" && writes == 2 {
					return injected
				}
				return dest.chunkedAdapterDestination.WriteParallel(ctx, records, opts)
			}
			dest.merge = func(ctx context.Context, opts destination.MergeOptions) error {
				merges++
				if failure == "snapshot merge" && merges == 1 || failure == "WAL merge" && merges == 2 {
					return injected
				}
				return dest.fakeDestination.MergeTable(ctx, opts)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.ErrorIs(t, loop.run(ctx, records), injected)
			require.Empty(t, committer.committed())
			position, err := manager.ResumePosition(t.Context(), "public.items")
			require.NoError(t, err)
			require.Equal(t, "00000000/00000010", position)
		})
	}
}

func TestStreamingSnapshotChunkPrematureEndCancelsLoad(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	records := make(chan source.RecordBatchResult, 2)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: &source.CDCSnapshotChunk{}}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 1)}
	close(records)
	t.Cleanup(func() {
		drainAndRelease(records)
		mem.AssertSize(t, 0)
	})
	canceled := make(chan struct{})
	dest.write = func(ctx context.Context, _ <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorContains(t, loop.run(ctx, records), "source ended before snapshot chunk completion")
	require.NoError(t, ctx.Err(), "chunk load waited for the outer timeout")
	select {
	case <-canceled:
	default:
		t.Fatal("snapshot writer was not canceled and joined")
	}
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	mem.AssertSize(t, 0)
}

func TestStreamingSnapshotChunkSourceErrorReleasesItsBatch(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	readErr := errors.New("snapshot read failed")
	records := make(chan source.RecordBatchResult, 2)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: &source.CDCSnapshotChunk{}}
	records <- source.RecordBatchResult{Batch: snapshotChunkTestBatch(mem, 1), Err: readErr}
	close(records)
	require.ErrorIs(t, loop.run(t.Context(), records), readErr)
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	mem.AssertSize(t, 0)
}

func TestStreamingSnapshotChunkTargetReplacementRejectsMerge(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	records := snapshotChunkTestRecords(t, mem, true)
	dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
		if err := dest.chunkedAdapterDestination.WriteParallel(ctx, records, opts); err != nil {
			return err
		}
		dest.stateMu.Lock()
		dest.incarnations["raw.items"] = "replacement"
		dest.stateMu.Unlock()
		return nil
	}
	dest.merge = func(ctx context.Context, opts destination.MergeOptions) error {
		actual, _, err := dest.CDCTargetIncarnation(ctx, opts.TargetTable)
		if err != nil {
			return err
		}
		if opts.CDCExpectedIncarnation != actual {
			return errors.New("physical incarnation changed")
		}
		return dest.fakeDestination.MergeTable(ctx, opts)
	}
	require.ErrorContains(t, loop.run(t.Context(), records), "physical incarnation changed")
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
}

func TestStreamingSnapshotChunkTransformedKeysDisableRange(t *testing.T) {
	for _, transformation := range []string{"mask", "column override"} {
		t.Run(transformation, func(t *testing.T) {
			loop, dest, _, _ := snapshotChunkTestLoop(t)
			if transformation == "mask" {
				loop.cfg.Mask = []string{"id:hash"}
			} else {
				loop.cfg.Columns = "id:bigint"
			}
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			require.NoError(t, loop.run(t.Context(), snapshotChunkTestRecords(t, mem, true)))
			require.Len(t, dest.mergeCalls, 2)
			require.True(t, dest.mergeCalls[0].CDCSnapshot)
			require.Nil(t, dest.mergeCalls[0].CDCSnapshotRange)
		})
	}
}

func TestStreamingSnapshotChunkShutdownDoesNotFlushQueuedPages(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	records := snapshotChunkTestRecords(t, mem, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, loop.shutdown(ctx, records), context.Canceled)
	require.Empty(t, dest.writeCalls)
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	require.Equal(t, 5, len(records))
}

func TestStreamingSerialSnapshotWindowMergesSpannedRangeOnce(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	first := &source.CDCSnapshotChunk{After: []string{"0"}, Last: []string{"2"}, OrderedIntegerKeys: true, DeferMerge: true}
	second := &source.CDCSnapshotChunk{After: []string{"2"}, Last: []string{"4"}, OrderedIntegerKeys: true}
	records := make(chan source.RecordBatchResult, 8)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: first}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 1)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: first}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: second}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 3)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: second}
	records <- source.RecordBatchResult{CDCFlush: true, CommitToken: source.CDCStateCommitToken{Position: "00000000/00000020", SourceCommitToken: "window"}}
	close(records)
	t.Cleanup(func() {
		drainAndRelease(records)
		mem.AssertSize(t, 0)
	})
	writes := 0
	dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
		writes++
		return dest.chunkedAdapterDestination.WriteParallel(ctx, records, opts)
	}
	require.NoError(t, loop.run(t.Context(), records))
	require.Equal(t, 2, writes)
	require.Len(t, dest.mergeCalls, 1)
	require.Equal(t, &destination.CDCSnapshotRange{After: []string{"0"}, Last: []string{"4"}}, dest.mergeCalls[0].CDCSnapshotRange)
	require.Len(t, dest.truncateCalls, 1)
	require.False(t, loop.tables["public.items"].snapshotWindowOpen)
	require.Len(t, committer.committed(), 1)
	mem.AssertSize(t, 0)
}

func TestStreamingSerialSnapshotWindowFailureDoesNotMerge(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	first := &source.CDCSnapshotChunk{After: []string{"0"}, Last: []string{"2"}, DeferMerge: true}
	second := &source.CDCSnapshotChunk{After: []string{"2"}, Last: []string{"4"}}
	records := make(chan source.RecordBatchResult, 8)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: first}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 1)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: first}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: second}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 3)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: second}
	records <- source.RecordBatchResult{CDCFlush: true, CommitToken: source.CDCStateCommitToken{Position: "00000000/00000020", SourceCommitToken: "window"}}
	close(records)
	t.Cleanup(func() {
		drainAndRelease(records)
		mem.AssertSize(t, 0)
	})
	writes := 0
	dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
		writes++
		if writes == 2 {
			for result := range records {
				if result.Batch != nil {
					result.Batch.Release()
				}
			}
			return errors.New("upload failed")
		}
		return dest.chunkedAdapterDestination.WriteParallel(ctx, records, opts)
	}
	require.ErrorContains(t, loop.run(t.Context(), records), "upload failed")
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	mem.AssertSize(t, 0)
}

func TestStreamingSerialSnapshotDeferredChunkIsNotAcknowledgedWhenSourceEnds(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	chunk := &source.CDCSnapshotChunk{After: []string{"0"}, Last: []string{"2"}, DeferMerge: true}
	records := make(chan source.RecordBatchResult, 4)
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunk: chunk}
	records <- source.RecordBatchResult{TableName: "public.items", Batch: snapshotChunkTestBatch(mem, 1)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCSnapshotChunkEnd: chunk}
	close(records)
	t.Cleanup(func() {
		drainAndRelease(records)
		mem.AssertSize(t, 0)
	})
	require.NoError(t, loop.run(t.Context(), records))
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	require.True(t, loop.tables["public.items"].snapshotWindowOpen)
	require.Equal(t, int64(1), loop.tables["public.items"].snapshotRows)
	mem.AssertSize(t, 0)
}

func TestBatchCatchUpMergesStagedWALOnce(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	var writes atomic.Int32
	var receivedMu sync.Mutex
	var received []int64
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		writes.Add(1)
		for result := range records {
			if result.Batch != nil {
				receivedMu.Lock()
				received = append(received, result.Batch.Column(0).(*array.Int64).Int64Values()...)
				receivedMu.Unlock()
				result.Batch.Release()
			}
		}
		return nil
	}
	var merges int
	dest.merge = func(context.Context, destination.MergeOptions) error {
		merges++
		return nil
	}
	for _, id := range []int64{1, 2} {
		require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
			TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, id),
		}))
	}
	require.Zero(t, merges)
	require.Empty(t, committer.committed())
	require.True(t, loop.tables["public.items"].stagedUnmerged)

	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000030", SourceCommitToken: "barrier"},
	}))
	require.Equal(t, int32(1), writes.Load())
	require.Equal(t, []int64{1, 2}, received)
	require.Equal(t, 1, merges)
	require.Len(t, committer.committed(), 1)
	require.False(t, loop.tables["public.items"].stagedUnmerged)
}

type countingIncarnationDestination struct {
	*snapshotChunkTestDestination
	incarnationCalls atomic.Int64
}

func (d *countingIncarnationDestination) CDCTargetIncarnation(ctx context.Context, table string) (string, bool, error) {
	d.incarnationCalls.Add(1)
	return d.snapshotChunkTestDestination.CDCTargetIncarnation(ctx, table)
}

func multiTableBatchCatchUpLoop(t *testing.T, tableNames []string) (*flushLoop, *countingIncarnationDestination, *CDCStateManager, *fakeCommitter) {
	t.Helper()
	base := &snapshotChunkTestDestination{chunkedAdapterDestination: &chunkedAdapterDestination{newCDCStateDestination()}}
	dest := &countingIncarnationDestination{snapshotChunkTestDestination: base}
	manager, err := NewCDCStateManager(dest, "batch-catchup", "raw.items", "")
	require.NoError(t, err)

	tables := make(map[string]*streamTableState, len(tableNames))
	snapshotPositions := make(map[string]string, len(tableNames))
	for _, sourceTable := range tableNames {
		destTable := "raw." + sourceTable
		require.NoError(t, manager.RegisterTable(t.Context(), sourceTable, destTable))
		st := mergeTableState(destTable)
		st.isCDC = true
		st.schema.Columns = append(st.schema.Columns,
			schema.Column{Name: destination.CDCLSNColumn, DataType: schema.TypeString},
			schema.Column{Name: destination.CDCDeletedColumn, DataType: schema.TypeBoolean},
		)
		tables[sourceTable] = st
		snapshotPositions[sourceTable] = "00000000/00000010"
	}
	require.NoError(t, manager.BeginRun(t.Context(), false))
	require.NoError(t, manager.Persist(t.Context(), source.CDCStateCommitToken{SnapshotPositions: snapshotPositions}))
	dest.incarnationCalls.Store(0)

	committer := &fakeCommitter{}
	cfg := config.DefaultConfig()
	cfg.CDCDeleteBehavior = config.CDCDeleteHard
	loop := newFlushLoop(dest, cfg, StreamingOptions{
		Strategy: config.StrategyMerge, StateManager: manager, Committer: committer,
		FlushInterval: time.Hour, FlushRecords: 1_000_000,
	}, tables)
	return loop, dest, manager, committer
}

func TestBatchCatchUpPipelinedMultiTableOverlap(t *testing.T) {
	loop, dest, _, committer := multiTableBatchCatchUpLoop(t, []string{"public.items", "public.orders", "public.quiet"})
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	firstBatchReceived := make(chan struct{})
	var mu sync.Mutex
	writesByTable := make(map[string]int)
	idsByTable := make(map[string][]int64)
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, opts destination.WriteOptions) error {
		mu.Lock()
		writesByTable[opts.Table]++
		mu.Unlock()
		first := true
		for result := range records {
			if result.Batch != nil {
				ids := result.Batch.Column(0).(*array.Int64).Int64Values()
				mu.Lock()
				idsByTable[opts.Table] = append(idsByTable[opts.Table], ids...)
				mu.Unlock()
				result.Batch.Release()
				if first && opts.Table == "raw.public.items_staging" {
					first = false
					close(firstBatchReceived)
				}
			}
		}
		return nil
	}

	records := make(chan source.RecordBatchResult, 16)
	done := make(chan error, 1)
	go func() {
		done <- loop.run(t.Context(), records)
	}()

	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1)}
	select {
	case <-firstBatchReceived:
	case <-time.After(5 * time.Second):
		t.Fatal("staged WAL writer did not start consuming while source was still open")
	}

	// While public.items's WriteParallel is still open, send more batches for
	// both public.items and public.orders without blocking.
	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 2)}
	records <- source.RecordBatchResult{TableName: "public.orders", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 10)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 3)}
	records <- source.RecordBatchResult{TableName: "public.orders", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 20)}
	records <- source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000030", SourceCommitToken: "barrier"},
	}
	close(records)

	require.NoError(t, <-done)
	require.Equal(t, map[string]int{
		"raw.public.items_staging":  1,
		"raw.public.orders_staging": 1,
	}, writesByTable)
	require.Equal(t, []int64{1, 2, 3}, idsByTable["raw.public.items_staging"])
	require.Equal(t, []int64{10, 20}, idsByTable["raw.public.orders_staging"])
	require.Len(t, dest.mergeCalls, 2)
	require.Len(t, committer.committed(), 1)
}

func TestBatchCatchUpSkipsIncarnationQueriesWhileStagingAndForQuietTables(t *testing.T) {
	tableNames := []string{"public.active", "public.quiet1", "public.quiet2", "public.quiet3", "public.quiet4"}
	loop, dest, _, committer := multiTableBatchCatchUpLoop(t, tableNames)
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		for result := range records {
			if result.Batch != nil {
				result.Batch.Release()
			}
		}
		return nil
	}

	for id := int64(1); id <= 5; id++ {
		require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
			TableName: "public.active", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, id),
		}))
	}
	require.Zero(t, dest.incarnationCalls.Load(), "staging-only batches must not query destination incarnations")

	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000030", SourceCommitToken: "barrier"},
	}))
	// 1 BindDestinationIncarnation for the single active table + 5 pre-write + 5 post-write checks in Persist.
	require.Equal(t, int64(1+len(tableNames)*2), dest.incarnationCalls.Load())
	require.Len(t, dest.mergeCalls, 1)
	require.Len(t, committer.committed(), 1)
}

func TestBatchCatchUpDetectsDestinationReplacementAtBarrier(t *testing.T) {
	loop, dest, manager, committer := multiTableBatchCatchUpLoop(t, []string{"public.items", "public.orders"})
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		for result := range records {
			if result.Batch != nil {
				result.Batch.Release()
			}
		}
		return nil
	}

	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1),
	}))
	dest.stateMu.Lock()
	dest.incarnations["raw.public.items"] = "recreated-target"
	dest.stateMu.Unlock()

	err := loop.processResult(t.Context(), source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000030", SourceCommitToken: "barrier"},
	})
	require.ErrorContains(t, err, "was replaced after its completed snapshot")
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	position, posErr := manager.ResumePosition(t.Context(), "public.items")
	require.NoError(t, posErr)
	require.Empty(t, position)
}

func TestBatchCatchUpWriterFailureFailsFastAndDoesNotAcknowledge(t *testing.T) {
	loop, dest, manager, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	injected := errors.New("snowflake PUT failed")
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		res, ok := <-records
		if ok && res.Batch != nil {
			res.Batch.Release()
		}
		return injected
	}

	// Keep records open to prove run() fails immediately on background writer
	// error without waiting for another source batch.
	records := make(chan source.RecordBatchResult, 4)
	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1)}
	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 2)}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := loop.run(ctx, records)
	require.ErrorIs(t, err, injected)
	require.NoError(t, ctx.Err(), "run waited for timeout instead of failing fast")
	close(records)
	drainAndRelease(records)

	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	position, posErr := manager.ResumePosition(t.Context(), "public.items")
	require.NoError(t, posErr)
	require.Equal(t, "00000000/00000010", position)
}

func TestBatchCatchUpCancelAbortsStagedWritersWithoutCommit(t *testing.T) {
	loop, dest, manager, committer := snapshotChunkTestLoop(t)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	started := make(chan struct{})
	writerCanceled := make(chan struct{})
	dest.write = func(ctx context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		res := <-records
		if res.Batch != nil {
			res.Batch.Release()
		}
		close(started)
		<-ctx.Done()
		close(writerCanceled)
		return ctx.Err()
	}

	ctx, cancel := context.WithCancel(t.Context())
	records := make(chan source.RecordBatchResult, 2)
	done := make(chan error, 1)
	go func() {
		done <- loop.run(ctx, records)
	}()

	records <- source.RecordBatchResult{TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1)}
	<-started
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after cancellation")
	}
	select {
	case <-writerCanceled:
	default:
		t.Fatal("staged WAL writer was not canceled")
	}
	close(records)
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
	position, posErr := manager.ResumePosition(t.Context(), "public.items")
	require.NoError(t, posErr)
	require.Equal(t, "00000000/00000010", position)
}

func TestBatchCatchUpTruncateFlushesStagedWALBeforeTruncating(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	var mu sync.Mutex
	var events []string
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		var ids []int64
		for result := range records {
			if result.Batch != nil {
				ids = append(ids, result.Batch.Column(0).(*array.Int64).Int64Values()...)
				result.Batch.Release()
			}
		}
		mu.Lock()
		events = append(events, fmt.Sprintf("write:%v", ids))
		mu.Unlock()
		return nil
	}
	dest.merge = func(ctx context.Context, opts destination.MergeOptions) error {
		mu.Lock()
		events = append(events, "merge")
		mu.Unlock()
		return dest.fakeDestination.MergeTable(ctx, opts)
	}
	dest.truncate = func(ctx context.Context, table, expected string) error {
		mu.Lock()
		events = append(events, "truncate:"+table)
		mu.Unlock()
		return dest.cdcStateDestination.TruncateCDCTableIfIncarnation(ctx, table, expected)
	}

	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1),
	}))
	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		TableName: "public.items", Truncate: true, CDCWALTruncate: true,
	}))
	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 2),
	}))
	require.NoError(t, loop.processResult(t.Context(), source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000030", SourceCommitToken: "barrier"},
	}))

	require.Equal(t, []string{"write:[1]", "merge", "truncate:raw.items", "write:[2]", "merge"}, events)
	require.Len(t, committer.committed(), 1)
}

func TestBatchCatchUpCancelWithNilReturningWriterReturnsCanceled(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	firstRead := make(chan struct{})
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		for res := range records {
			if res.Batch != nil {
				res.Batch.Release()
			}
			select {
			case <-firstRead:
			default:
				close(firstRead)
			}
		}
		// Simulate a destination that ignores ctx cancellation after draining and returns nil.
		return nil
	}

	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, loop.processResult(ctx, source.RecordBatchResult{
		TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 1),
	}))
	<-firstRead
	cancel()

	// Dropping batch 2 on a canceled context must return context.Canceled, never nil.
	err := loop.processResult(ctx, source.RecordBatchResult{
		TableName: "public.items", CDCStageWithoutMerge: true, Batch: snapshotChunkTestBatch(mem, 2),
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, dest.mergeCalls)
	require.Empty(t, committer.committed())
}

func TestBatchCatchUpTickerDoesNotPrematurelyFlushStagedWAL(t *testing.T) {
	loop, dest, _, committer := snapshotChunkTestLoop(t)
	loop.opts.FlushInterval = 5 * time.Millisecond
	defer loop.abortStagedWAL()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	firstRead := make(chan struct{})
	var writes atomic.Int32
	var merges atomic.Int32
	dest.write = func(_ context.Context, records <-chan source.RecordBatchResult, _ destination.WriteOptions) error {
		writes.Add(1)
		for res := range records {
			if res.Batch != nil {
				res.Batch.Release()
			}
			select {
			case <-firstRead:
			default:
				close(firstRead)
			}
		}
		return nil
	}
	dest.merge = func(ctx context.Context, opts destination.MergeOptions) error {
		merges.Add(1)
		return dest.fakeDestination.MergeTable(ctx, opts)
	}

	records := make(chan source.RecordBatchResult, 4)
	done := make(chan error, 1)
	go func() {
		done <- loop.run(t.Context(), records)
	}()

	records <- source.RecordBatchResult{
		TableName:            "public.items",
		CDCStageWithoutMerge: true,
		Batch:                snapshotChunkTestBatch(mem, 1),
		CommitToken:          source.CDCStateCommitToken{Position: "00000000/00000015", SourceCommitToken: "mid"},
	}
	<-firstRead

	// Wait through several ticker intervals; the open stagedWAL session must not flush early.
	time.Sleep(35 * time.Millisecond)
	require.Zero(t, merges.Load())
	require.Empty(t, committer.committed())

	records <- source.RecordBatchResult{
		TableName:            "public.items",
		CDCStageWithoutMerge: true,
		Batch:                snapshotChunkTestBatch(mem, 2),
	}
	records <- source.RecordBatchResult{
		CDCFlush:    true,
		CommitToken: source.CDCStateCommitToken{Position: "00000000/00000020", SourceCommitToken: "barrier"},
	}
	close(records)

	require.NoError(t, <-done)
	require.Equal(t, int32(1), writes.Load())
	require.Len(t, dest.mergeCalls, 1)
	require.Len(t, committer.committed(), 1)
}
