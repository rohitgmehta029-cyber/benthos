// Copyright 2025 Redpanda Data, Inc.

package manager

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/internal/component/output"
	"github.com/redpanda-data/benthos/v4/internal/manager/mock"
	"github.com/redpanda-data/benthos/v4/internal/message"
)

func TestOutputWrapperShutdown(t *testing.T) {
	tCtx, done := context.WithTimeout(t.Context(), time.Second*30)
	defer done()

	mOutput := &mock.OutputChanneled{
		TChan: make(<-chan message.Transaction),
	}

	mWrapped, err := wrapOutput(mOutput)
	require.NoError(t, err)

	wg := sync.WaitGroup{}
	wg.Go(func() {
		for ts := range mOutput.TChan {
			assert.NoError(t, ts.Ack(tCtx, nil))
		}
	})

	// Trigger Async Shutdown
	go func() {
		time.Sleep(time.Millisecond * 50)
		mWrapped.TriggerStopConsuming()
	}()

	for range 1000 {
		require.NoError(t, mWrapped.WriteTransaction(tCtx, message.NewTransactionFunc(message.Batch{
			message.NewPart([]byte("hello world")),
		}, func(ctx context.Context, err error) error {
			return nil
		})))
	}

	wg.Wait()
}

type discardSink struct {
	output.AsyncSink
}

func (discardSink) Connect(context.Context) error { return nil }

func (discardSink) Close(context.Context) error { return nil }

func TestOutputWrapperCloseWithoutStart(t *testing.T) {
	ctx, done := context.WithTimeout(t.Context(), time.Second*5)
	defer done()

	w, err := output.NewAsyncWriter("discard", 1, false, discardSink{}, mock.NewManager())
	require.NoError(t, err)

	mWrapped, err := wrapOutput(w)
	require.NoError(t, err)

	mWrapped.TriggerStopConsuming()
	require.NoError(t, mWrapped.WaitForClose(ctx))

	// Closing again must not block either.
	require.NoError(t, mWrapped.WaitForClose(ctx))
}

func TestOutputWrapperCloseAfterStart(t *testing.T) {
	ctx, done := context.WithTimeout(t.Context(), time.Second*5)
	defer done()

	w, err := output.NewAsyncWriter("discard", 1, false, discardSink{}, mock.NewManager())
	require.NoError(t, err)

	mWrapped, err := wrapOutput(w)
	require.NoError(t, err)

	mWrapped.TriggerStartConsuming()

	// A started output that has not been told to stop is still waited for.
	waitCtx, waitDone := context.WithTimeout(ctx, time.Millisecond*50)
	defer waitDone()
	require.ErrorIs(t, mWrapped.WaitForClose(waitCtx), context.DeadlineExceeded)

	mWrapped.TriggerStopConsuming()
	require.NoError(t, mWrapped.WaitForClose(ctx))
}
