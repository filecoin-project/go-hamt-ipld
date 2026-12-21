package hamt

import (
	"context"
	"fmt"
	"testing"

	cbor "github.com/ipfs/go-ipld-cbor"
	"github.com/stretchr/testify/require"
	cbg "github.com/whyrusleeping/cbor-gen"
)

func TestDiffSeparateStoresAddedShard(t *testing.T) {
	ctx := context.Background()
	prevStore := cbor.NewCborStore(newMockBlocks())
	curStore := cbor.NewCborStore(newMockBlocks())

	prevNode, err := NewNode(prevStore, UseTreeBitWidth(4))
	require.NoError(t, err)
	prevCid, err := prevStore.Put(ctx, prevNode)
	require.NoError(t, err)

	// Populate curNode in a separate store with enough keys to create child shards.
	curNode, err := NewNode(curStore, UseTreeBitWidth(4))
	require.NoError(t, err)
	const numKeys = 100
	for i := 0; i < numKeys; i++ {
		val := cbg.CborInt(i)
		require.NoError(t, curNode.Set(ctx, fmt.Sprintf("key-%d", i), &val))
	}
	require.NoError(t, curNode.Flush(ctx))
	curCid, err := curStore.Put(ctx, curNode)
	require.NoError(t, err)

	t.Run("Diff", func(t *testing.T) {
		changes, err := Diff(ctx, prevStore, curStore, prevCid, curCid, UseTreeBitWidth(4))
		require.NoError(t, err)
		require.Len(t, changes, numKeys)
	})

	t.Run("ParallelDiff", func(t *testing.T) {
		changes, err := ParallelDiff(ctx, prevStore, curStore, prevCid, curCid, 4, UseTreeBitWidth(4))
		require.NoError(t, err)
		require.Len(t, changes, numKeys)
	})
}
