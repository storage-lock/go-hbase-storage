# Changelog

## v0.2.2
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25

## v0.2.1
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.2.0
_发布日期：2026-12-30_

### 新增

- HBase 存储真实实现（CheckAndMutate CAS）

### 变更

- 依赖 go-storage v0.1.1 / go-storage-lock v0.3.2（抽象层契约收口）

### 文档

- 补 README（能力声明、构造函数与建锁前提）


### 新增：真实实现（此前是空壳占位）

基于 Apache HBase 的 `CheckAndMutate` 实现 CAS（服务端原子比较后写）：
`CreateWithVersion` / `UpdateWithVersion` / `DeleteWithVersion` / `Get` / `List`。
版本号单独存放在 `lock:version` cell 作为比较目标，数据在 `lock:data`。

- 客户端：`github.com/tsuna/gohbase`（纯 Go，无需 CGO）
- 不自称 CapabilityReliableTime：HBase 不向客户端暴露服务端时钟，
  必须注入 TimeProvider（如 NTP）

**验证状态**：编译/vet/单元测试通过；语义集成测试已写好，但**尚未在真实
HBase 集群上跑通**——本地容器镜像的 Thrift 端口与 ZK 注册地址不匹配，
本地单机模式受 WAL/文件系统限制。部署到真实 HBase 集群后设置
`STORAGE_LOCK_HBASE_ZK` 即可运行 `hbase_semantics_test.go` 中的全部断言。

## v0.0.2
_发布日期：2026-10-24_

- build: require published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace
