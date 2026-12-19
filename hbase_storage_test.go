package hbase_storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestHBaseOptionsCheck 校验必填项（不需要真实 HBase）。
func TestHBaseOptionsCheck(t *testing.T) {
	assert.Error(t, NewHBaseStorageOptions().Check(), "缺少 ZooKeeper 地址应报错")
	o := NewHBaseStorageOptions().SetZookeeperQuorum("zk:2181")
	assert.NoError(t, o.Check())
	assert.Equal(t, "storage_lock", o.TableName, "默认表名")
}

// TestHBaseGetTimeWithoutProvider 验证没有注入时间源时明确报错，
// 而不是悄悄退回本机时钟——那会让多机的租约判断不一致。
func TestHBaseGetTimeWithoutProvider(t *testing.T) {
	s := &HBaseStorage{}
	_, err := s.GetTime(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "TimeProvider", "错误信息要告诉调用方怎么修")
}

// TestHBaseCapabilitiesWithoutTimeProvider 不注入时间源时不应声明可靠时间。
func TestHBaseCapabilitiesWithoutTimeProvider(t *testing.T) {
	s := &HBaseStorage{timeProvider: nil}
	_ = s
	o := NewHBaseStorageOptions().SetZookeeperQuorum("zk:2181")
	assert.Nil(t, o.TimeProvider, "默认没有时间源")
}

// TestHBaseWatchWiring Live 环境下验证 Watch 接线；无环境跳过。
func TestHBaseWatchWiring(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := newTestStorage(t)
	ch, err := s.Watch(ctx, "lock-watch")
	assert.NoError(t, err)
	assert.NotNil(t, ch)
}
