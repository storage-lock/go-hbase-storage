package hbase_storage

// HBase 存储的语义验证。
//
// 这些用例跑在**真实 HBase** 上（由 STORAGE_LOCK_HBASE_ZK 指定 ZooKeeper 地址）；
// 没有环境时跳过，而不是假装通过。
//
// 重点验证的是 CAS：Create/Update/Delete 都必须原子地"先比较再写"，
// 否则两个进程可能同时认为自己是锁的持有者。

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestStorage(t *testing.T) *HBaseStorage {
	t.Helper()
	zk := os.Getenv("STORAGE_LOCK_HBASE_ZK")
	if zk == "" {
		t.Skip("未设置 STORAGE_LOCK_HBASE_ZK，跳过 HBase 集成测试")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s, err := NewHBaseStorage(ctx, NewHBaseStorageOptions().
		SetZookeeperQuorum(zk).
		SetTableName("storage_lock_test").
		SetTimeProvider(fixedTimeProvider{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// fixedTimeProvider 是测试用的可控时间源：HBase 不提供服务端时钟，
// 生产部署应注入 NTP 源，测试里取系统时间即可（只验证 CAS 语义）。
type fixedTimeProvider struct{}

func (fixedTimeProvider) GetTime(context.Context) (time.Time, error) {
	return time.Now().UTC(), nil
}

func TestHBaseCapabilities(t *testing.T) {
	s := newTestStorage(t)
	caps := s.Capabilities()
	assert.Contains(t, caps, storage.CapabilityCAS)
	assert.Contains(t, caps, storage.CapabilityReliableTime, "注入了时间源才应声明可靠时间")
}

// TestHBaseCreateIsExclusive 是最核心的断言：同一 lockId 只能创建成功一次。
func TestHBaseCreateIsExclusive(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	id := "create-" + time.Now().Format("150405.000000000")
	info := &storage.LockInformation{LockId: id, OwnerId: "a", Version: 1}

	require.NoError(t, s.CreateWithVersion(ctx, id, 1, info))
	err := s.CreateWithVersion(ctx, id, 1, info)
	assert.ErrorIs(t, err, storage_lock.ErrLockAlreadyExists, "重复创建必须失败")
}

// TestHBaseUpdateRequiresVersion 验证 Update 是 CAS：版本不符必须 ErrVersionMiss。
func TestHBaseUpdateRequiresVersion(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	id := "update-" + time.Now().Format("150405.000000000")
	info := &storage.LockInformation{LockId: id, OwnerId: "a", Version: 1}
	require.NoError(t, s.CreateWithVersion(ctx, id, 1, info))

	next := &storage.LockInformation{LockId: id, OwnerId: "b", Version: 2}
	assert.ErrorIs(t, s.UpdateWithVersion(ctx, id, 99, 100, next), storage_lock.ErrVersionMiss,
		"版本不符必须返回 ErrVersionMiss")
	require.NoError(t, s.UpdateWithVersion(ctx, id, 1, 2, next), "版本相符必须成功")

	raw, err := s.Get(ctx, id)
	require.NoError(t, err)
	assert.Contains(t, raw, `"owner_id":"b"`, "更新后应读到新 owner")
}

// TestHBaseDeleteRequiresVersion 验证删除同样是 CAS。
func TestHBaseDeleteRequiresVersion(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	id := "delete-" + time.Now().Format("150405.000000000")
	info := &storage.LockInformation{LockId: id, OwnerId: "a", Version: 1}
	require.NoError(t, s.CreateWithVersion(ctx, id, 1, info))

	assert.ErrorIs(t, s.DeleteWithVersion(ctx, id, 99, info), storage_lock.ErrVersionMiss)
	require.NoError(t, s.DeleteWithVersion(ctx, id, 1, info))

	_, err := s.Get(ctx, id)
	assert.ErrorIs(t, err, storage_lock.ErrLockNotFound, "删除后应读不到")
}

// TestHBaseGetMissing 验证不存在的记录返回 ErrLockNotFound（而不是空串或随机错误）。
func TestHBaseGetMissing(t *testing.T) {
	s := newTestStorage(t)
	_, err := s.Get(context.Background(), "definitely-absent-"+time.Now().Format("150405"))
	assert.ErrorIs(t, err, storage_lock.ErrLockNotFound)
}

// TestHBaseConcurrentCreateOnlyOneWins 验证并发下只有一个创建成功。
func TestHBaseConcurrentCreateOnlyOneWins(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	id := "race-" + time.Now().Format("150405.000000000")

	const n = 8
	results := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			info := &storage.LockInformation{LockId: id, OwnerId: "o", Version: 1}
			results <- s.CreateWithVersion(ctx, id, 1, info)
		}()
	}
	ok := 0
	for i := 0; i < n; i++ {
		if err := <-results; err == nil {
			ok++
		}
	}
	assert.Equal(t, 1, ok, "并发创建必须只有 1 个成功")
}

// TestHBaseListReturnsRecords 验证 List 能读回写入的记录。
func TestHBaseListReturnsRecords(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	id := "list-" + time.Now().Format("150405.000000000")
	info := &storage.LockInformation{LockId: id, OwnerId: "a", Version: 1}
	require.NoError(t, s.CreateWithVersion(ctx, id, 1, info))

	iter, err := s.List(ctx)
	require.NoError(t, err)
	found := false
	for iter.Next() {
		if iter.Value().LockId == id {
			found = true
			break
		}
	}
	assert.True(t, found, "List 应包含刚写入的记录")
}
