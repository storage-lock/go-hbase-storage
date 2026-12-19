package hbase_storage

import (
	"errors"

	"github.com/storage-lock/go-storage"
)

// HBaseStorageOptions 配置 HBase 存储。
type HBaseStorageOptions struct {
	// ZookeeperQuorum 是 HBase 的 ZooKeeper 连接串，例如 "zk1:2181,zk2:2181"。
	ZookeeperQuorum string
	// TableName 存放锁记录的表名。
	TableName string
	// TimeProvider 是可信时间源（如 NTP）。
	//
	// HBase 没有对客户端可见的服务端时钟，因此不注入就等于"没有可靠时间"，
	// 上层建锁时会拒绝使用——这是刻意的，而不是悄悄用本机时钟。
	TimeProvider storage.TimeProvider
}

// NewHBaseStorageOptions 用默认表名创建配置。
func NewHBaseStorageOptions() *HBaseStorageOptions {
	return &HBaseStorageOptions{TableName: "storage_lock"}
}

func (x *HBaseStorageOptions) SetZookeeperQuorum(v string) *HBaseStorageOptions {
	x.ZookeeperQuorum = v
	return x
}

func (x *HBaseStorageOptions) SetTableName(v string) *HBaseStorageOptions {
	x.TableName = v
	return x
}

func (x *HBaseStorageOptions) SetTimeProvider(p storage.TimeProvider) *HBaseStorageOptions {
	x.TimeProvider = p
	return x
}

// Check 校验必填项。
func (x *HBaseStorageOptions) Check() error {
	if x.ZookeeperQuorum == "" {
		return errors.New("hbase: ZookeeperQuorum is required")
	}
	if x.TableName == "" {
		x.TableName = "storage_lock"
	}
	return nil
}
