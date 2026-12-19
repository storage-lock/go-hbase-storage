package hbase_storage

// 基于 Apache HBase 的存储实现。
//
// ## 为什么 HBase 适合做分布式锁
//
// HBase 的 `CheckAndMutate` 是**服务端原子操作**：先比较某个 cell，
// 条件成立才应用变更，整个过程由 RegionServer 完成，不存在
// "先 Get 再 Put" 的竞态窗口。这正是 CAS 需要的语义。
//
// ## 记录布局
//
//	row key   = lockId
//	family    = "lock"
//	qualifier = "version" → 版本号（十进制）；"data" → LockInformation JSON
//
// 版本号单独占一个 cell 是刻意的：CheckAndMutate 只能对单个 qualifier 做比较，
// 把它当"版本令牌"后，判定条件就是纯数字比较，不受 JSON 长度影响。
//
// ## 时间来源
//
// HBase 不向客户端暴露服务端时钟，因此本实现**不自称 CapabilityReliableTime**，
// 而是接受注入的 TimeProvider（如 NTP）。没注入时 `GetTime` 明确报错，
// 而不是悄悄用本机时钟——多机各算各的会导致租约判断不一致。
import (
	"context"
	"fmt"
	"io"
	"strconv"
	"time"

	go_iterator "github.com/golang-infrastructure/go-iterator"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/tsuna/gohbase"
	"github.com/tsuna/gohbase/filter"
	"github.com/tsuna/gohbase/hrpc"
	"github.com/tsuna/gohbase/pb"
)

const (
	StorageName  = "hbase-storage"
	ColumnFamily = "lock"

	qualifierVersion = "version"
	qualifierData    = "data"
)

var _ storage.Storage = &HBaseStorage{}

// HBaseStorage 基于 Apache HBase 的存储实现。
type HBaseStorage struct {
	client       gohbase.Client
	admin        gohbase.AdminClient
	table        string
	timeProvider storage.TimeProvider
	caps         []storage.StorageCapability
}

// NewHBaseStorage 连接 HBase 并确保表存在。
func NewHBaseStorage(ctx context.Context, options *HBaseStorageOptions) (*HBaseStorage, error) {
	if err := options.Check(); err != nil {
		return nil, err
	}
	s := &HBaseStorage{
		client:       gohbase.NewClient(options.ZookeeperQuorum),
		admin:        gohbase.NewAdminClient(options.ZookeeperQuorum),
		table:        options.TableName,
		timeProvider: options.TimeProvider,
	}
	s.caps = []storage.StorageCapability{storage.CapabilityCAS, storage.CapabilityWatch}
	if s.timeProvider != nil {
		s.caps = append(s.caps, storage.CapabilityReliableTime)
	}
	if err := s.Init(ctx); err != nil {
		_ = s.Close(ctx)
		return nil, err
	}
	return s, nil
}

func (x *HBaseStorage) GetName() string { return StorageName }

func (x *HBaseStorage) Capabilities() []storage.StorageCapability { return x.caps }

func (x *HBaseStorage) Watch(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	return storage.NewPollingLockWatcher(x, 500*time.Millisecond).Watch(ctx, lockId)
}

// Init 确保表与列族存在；可重复调用。
func (x *HBaseStorage) Init(ctx context.Context) error {
	exists, err := x.tableExists(ctx)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	// families 的 map 值是该列族的属性（版本数、压缩等），空 map 表示用默认值。
	families := map[string]map[string]string{ColumnFamily: {}}
	if err := x.admin.CreateTable(hrpc.NewCreateTable(ctx, []byte(x.table), families)); err != nil {
		// 并发初始化可能已有人建好：以"表是否存在"为准，不把重复建表当失败。
		if ok, _ := x.tableExists(ctx); ok {
			return nil
		}
		return fmt.Errorf("hbase: create table %q: %w", x.table, err)
	}
	return nil
}

func (x *HBaseStorage) tableExists(ctx context.Context) (bool, error) {
	req, err := hrpc.NewListTableNames(ctx)
	if err != nil {
		return false, fmt.Errorf("hbase: build list request: %w", err)
	}
	names, err := x.admin.ListTableNames(req)
	if err != nil {
		return false, fmt.Errorf("hbase: list tables: %w", err)
	}
	for _, n := range names {
		if n.GetQualifier() != nil && string(n.GetQualifier()) == x.table {
			return true, nil
		}
	}
	return false, nil
}

// versionComparator 构造"cell 值等于 v"的比较器。
func versionComparator(v string) filter.Comparator {
	return filter.NewBinaryComparator(filter.NewByteArrayComparable([]byte(v)))
}

// CreateWithVersion 仅在行不存在时插入。
func (x *HBaseStorage) CreateWithVersion(ctx context.Context, lockId string, version storage.Version,
	lockInformation *storage.LockInformation) error {
	put, err := hrpc.NewPutStr(ctx, x.table, lockId, map[string]map[string][]byte{
		ColumnFamily: {
			qualifierVersion: []byte(strconv.FormatUint(uint64(version), 10)),
			qualifierData:    []byte(lockInformation.ToJsonString()),
		},
	})
	if err != nil {
		return err
	}
	// 行不存在时该 cell 为空串：用"等于空串"表达"必须还没有这一行"。
	cam, err := hrpc.NewCheckAndMutate(put, ColumnFamily, qualifierVersion,
		pb.CompareType_EQUAL, versionComparator(""))
	if err != nil {
		return err
	}
	ok, err := x.client.CheckAndMutate(cam)
	if err != nil {
		return fmt.Errorf("hbase: create %q: %w", lockId, err)
	}
	if !ok {
		return storage_lock.ErrLockAlreadyExists
	}
	return nil
}

// UpdateWithVersion 仅在当前版本等于 expectedVersion 时更新。
func (x *HBaseStorage) UpdateWithVersion(ctx context.Context, lockId string,
	expectedVersion, newVersion storage.Version, lockInformation *storage.LockInformation) error {
	put, err := hrpc.NewPutStr(ctx, x.table, lockId, map[string]map[string][]byte{
		ColumnFamily: {
			qualifierVersion: []byte(strconv.FormatUint(uint64(newVersion), 10)),
			qualifierData:    []byte(lockInformation.ToJsonString()),
		},
	})
	if err != nil {
		return err
	}
	cam, err := hrpc.NewCheckAndMutate(put, ColumnFamily, qualifierVersion,
		pb.CompareType_EQUAL, versionComparator(strconv.FormatUint(uint64(expectedVersion), 10)))
	if err != nil {
		return err
	}
	ok, err := x.client.CheckAndMutate(cam)
	if err != nil {
		return fmt.Errorf("hbase: update %q: %w", lockId, err)
	}
	if !ok {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// DeleteWithVersion 仅在当前版本等于 expectedVersion 时删除。
func (x *HBaseStorage) DeleteWithVersion(ctx context.Context, lockId string,
	expectedVersion storage.Version, lockInformation *storage.LockInformation) error {
	// 空的 map[string]map[string][]byte 表示删除该行的整个列族。
	del, err := hrpc.NewDelStr(ctx, x.table, lockId, map[string]map[string][]byte{ColumnFamily: {}})
	if err != nil {
		return err
	}
	cam, err := hrpc.NewCheckAndMutate(del, ColumnFamily, qualifierVersion,
		pb.CompareType_EQUAL, versionComparator(strconv.FormatUint(uint64(expectedVersion), 10)))
	if err != nil {
		return err
	}
	ok, err := x.client.CheckAndMutate(cam)
	if err != nil {
		return fmt.Errorf("hbase: delete %q: %w", lockId, err)
	}
	if !ok {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// Get 返回锁记录 JSON；行不存在时返回 ErrLockNotFound。
func (x *HBaseStorage) Get(ctx context.Context, lockId string) (string, error) {
	get, err := hrpc.NewGetStr(ctx, x.table, lockId)
	if err != nil {
		return "", err
	}
	result, err := x.client.Get(get)
	if err != nil {
		return "", fmt.Errorf("hbase: get %q: %w", lockId, err)
	}
	if result == nil {
		return "", storage_lock.ErrLockNotFound
	}
	if v, ok := cellValue(result, qualifierData); ok {
		return v, nil
	}
	return "", storage_lock.ErrLockNotFound
}

// GetTime 返回注入的时间源；未注入时报错而不是退回本机时钟。
func (x *HBaseStorage) GetTime(ctx context.Context) (time.Time, error) {
	if x.timeProvider == nil {
		return time.Time{}, fmt.Errorf(
			"hbase: no reliable time source configured; inject StorageOptions.TimeProvider " +
				"(e.g. an NTP provider): HBase exposes no server-side clock to clients")
	}
	return x.timeProvider.GetTime(ctx)
}

func (x *HBaseStorage) Close(ctx context.Context) error {
	if x.client != nil {
		x.client.Close()
	}
	// AdminClient 没有独立的 Close：它的连接由 client 关闭时一并回收。
	// admin 为 nil 时此处无操作。
	_ = x.admin
	return nil
}

// List 扫描全表返回所有锁记录。
func (x *HBaseStorage) List(ctx context.Context) (go_iterator.Iterator[*storage.LockInformation], error) {
	scan, err := hrpc.NewScanStr(ctx, x.table)
	if err != nil {
		return nil, err
	}
	scanner := x.client.Scan(scan)
	rows := make([]*storage.LockInformation, 0)
	for {
		result, err := scanner.Next()
		if err != nil {
			// 正常结束是 io.EOF；其它错误必须上抛，否则会静默返回不完整列表。
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("hbase: scan: %w", err)
		}
		if result == nil {
			continue
		}
		raw, ok := cellValue(result, qualifierData)
		if !ok || raw == "" {
			continue
		}
		info, err := storage.LockInformationFromJsonString(raw)
		if err != nil {
			return nil, fmt.Errorf("hbase: corrupt record: %w", err)
		}
		rows = append(rows, info)
	}
	return go_iterator.FromSlice(rows), nil
}

// cellValue 取指定 qualifier 的值。
func cellValue(r *hrpc.Result, qualifier string) (string, bool) {
	for _, c := range r.Cells {
		if string(c.Qualifier) == qualifier {
			return string(c.Value), true
		}
	}
	return "", false
}
