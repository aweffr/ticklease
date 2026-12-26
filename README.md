# ticklease

[![Test and release](https://github.com/aweffr/ticklease/actions/workflows/test.yml/badge.svg)](https://github.com/aweffr/ticklease/actions/workflows/test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/aweffr/ticklease.svg)](https://pkg.go.dev/github.com/aweffr/ticklease)

**Go 1.25+ 的嵌入式定时任务库。**
业务进程共用一个 MySQL 8.0–8.4 或 PostgreSQL 15–19 数据库。
每个实例都能生成、领取和恢复任务，无需独立调度服务、选主、Redis 或消息队列。

**核心库没有外部 Go 模块依赖。** [内置解析器](internal/cron) 源自 robfig/cron v3.0.1，保留上游 MIT 许可。数据库连接池和驱动由应用提供。

[可编译的接入示例](example_test.go) · [并发与故障设计](DESIGN.md) · [可运行的 HTTP 示例](examples/web) · [双库集成测试](integration)

## 使用场景

- 每天 08:00 生成报表。部署多个副本，同一计划时间共享一条运行记录。
- 业务事务提交时写入异步任务。事务回滚时任务也随之回滚。
- 临时故障后按固定间隔重试，记录每次领取的实例、起止时间和错误。进程崩溃同样消耗尝试次数。

**一次运行可能调用处理函数多次。** 外部系统用 `Task.RunID` 去重。同一运行的每次领取都有递增的 `Task.Attempt`。如首次领取后进程在函数开始前退出，首次尝试也会记入上限。

## 最小接入

```sh
go get github.com/aweffr/ticklease@v1.3.0
```

下面使用 MySQL 和应用已有的 `*sql.DB`。PostgreSQL 的构造方式见下一节。部署时先执行一次 `s.Migrate(ctx)` 创建三张表。下面的函数展示首次启动方式，正式部署可将迁移移到独立命令。所有实例运行相同代码。

```go
package jobs

import (
    "context"
    "database/sql"
    "log/slog"
    "time"
    _ "time/tzdata"

    "github.com/aweffr/ticklease"
)

func Serve(ctx context.Context, db *sql.DB) error {
    s, err := ticklease.New(ticklease.MySQL(db), ticklease.Config{
        PollInterval: 500 * time.Millisecond,
        Lease:        30 * time.Second,
        Concurrency:  4,
    })
    if err != nil {
        return err
    }
    if err := s.Migrate(ctx); err != nil {
        return err
    }
    if err := s.Register(ticklease.Job{
        Name:        "daily.check",
        Cron:        "0 8 * * *",
        TimeZone:    "Asia/Shanghai",
        MaxAttempts: 4,
        RetryDelay:  30 * time.Second,
        Timeout:     10 * time.Second,
        Handler: func(ctx context.Context, t ticklease.Task) error {
            slog.InfoContext(ctx, "checking database", "run", t.RunID, "attempt", t.Attempt)
            return db.PingContext(ctx)
        },
    }); err != nil {
        return err
    }
    return s.Run(ctx)
}
```

- MySQL 使用 `ticklease.MySQL(db)`，可选 `github.com/go-sql-driver/mysql`。使用支持事务的 InnoDB。
- 所有调度读写都连接同一个可写主库。需要独立的任务空间时可设置 `TablePrefix`。
- Web 服务在开始监听前调用 `s.Start(startupCtx)`，同步检查表和计划。成功后即可释放启动上下文。
- 收到退出信号后，用独立的限时上下文并行关闭 HTTP 服务和调度器。
  `s.Shutdown(ctx)` 先停止领取，等待在途任务完成并回写，最后由应用关闭数据库。见 [Web 示例](examples/web/main.go)。
- 独立任务进程用 `s.Run(ctx)` 阻塞运行。取消后最多等待 30 秒。每个调度器只能启动一次。

## PostgreSQL

```sh
go get github.com/aweffr/ticklease/drivers/postgres@v1.3.0
```

导入 `github.com/aweffr/ticklease/drivers/postgres`。使用已有的 `*pgxpool.Pool` 时，默认从池配置创建一个独立的监听连接。先停止调度器，再关闭适配器，最后由应用关闭连接池。

```go
source := postgres.New(pool)
defer source.Close() // 仅释放 database/sql 包装器
s, err := ticklease.New(source, ticklease.Config{})
```

| 连接方式 | 第一个参数 |
| --- | --- |
| pgxpool 直连 | `postgres.New(pool)` |
| pgxpool 经 PgBouncer Transaction Pooling | `postgres.New(pool, postgres.WithListenerDSN(directDSN))` |
| database/sql、sqlx、GORM | `postgres.NewSQL(db, postgres.WithListenerDSN(directDSN))`，其中 db 为底层 `*sql.DB` |
| 只轮询 | `postgres.NewSQL(db)`，第二个参数设为 `ticklease.Config{DisableNotify: true}` |

每个开启通知的调度器启动后额外占用一个会话。监听地址必须直连同一写库或使用 Session Pooling。业务连接可以走 Transaction Pooling。无法提供独立会话时应显式关闭通知。探测成功不能保证事务池长期保留订阅。Statement Pooling 不支持任务事务。

- 默认在入队事务内调用 `pg_notify`。通知只在提交后投递。数据库拒绝通知时，写入或提交也会失败。需要 `PREPARE TRANSACTION` 的应用应关闭通知。
- 监听健康时，数据库时间决定下一次到期检查。每 30 秒独立补扫一次，每 60 秒验证通知链路。领取和续租不广播，新租约过期可能额外等待接近 30 秒才被发现。
- 监听断开或探测失败后按 `PollInterval` 轮询，重连成功后补扫。用 `s.Stats()` 查看 `NotifyState`、业务通知数、重连次数、最近验证成功时间和降级起点。启动验证完成前状态为 `NotifyDegraded`。降级和恢复会写结构化日志。
- **v1.3.0 包含不兼容的 Go API 变更。** 请停机升级并按[迁移指南](releases/v1.3.0.md)调整构造函数和事务参数。启动前统一执行一次 `s.Migrate(ctx)`，为计划表补充迟到策略列。

## 数据库时钟和表前缀

**调度以写库的时间为准。** 周期计划、到期判断、领取、续租、过期回收、重试及执行记录都使用数据库时间。应用进程通过单调时钟控制轮询间隔和超时。读取数据库时间失败时不会回退到本机日期。

- 立即入队省略 `Request.At`。`EnqueueTx` 在调用方事务的插入语句中取时，长事务也能得到入队时刻。
- 显式传入的 `Request.At` 是绝对时间。要从现在起延迟 30 分钟，可先调用 `now, err := s.Now(ctx)`，检查错误后传入 `now.Add(30 * time.Minute)`。在开始业务事务前读取，重试同一请求时复用原定时刻。参见[订单到期示例](example_test.go)。
- 共享任务的实例须使用相同前缀。
  `ticklease.Config{TablePrefix: "orders"}` 会创建 `orders_tl_schedules`、`orders_tl_runs`、`orders_tl_attempts`，索引也带前缀。
  空值继续使用 `tl_*`。
- 非空前缀需匹配 `^[a-z][a-z0-9_]{0,45}$`。
  使用 1 至 46 个字符，以小写英文字母开头，后续允许小写字母、数字和下划线。
  库自动添加分隔符。
  非法值在 `New` 时返回错误。
- 计划表包含 `schedule_version` 和 `max_late_ms` 列。升级时由单个迁移进程执行 `Migrate`，需要 ALTER 权限。原计划默认允许补跑。

## 滚动发布时修改计划

`Job.ScheduleVersion` 按任务名独立递增，默认值是 1。修改 Cron 或时区时同时提高版本。比如把每天 08:00 的检查改到 09:00，注册时使用以下配置。

```go
job := ticklease.Job{
    Name:            "daily.check",
    Cron:            "0 9 * * *",
    TimeZone:        "Asia/Shanghai",
    ScheduleVersion: 2,
    Handler:         checkDatabase,
}
```

- 新版本启动成功后，已运行和重新启动的低版本副本都按数据库中的新计划调度。版本只控制时间规则，处理函数仍由领取任务的实例提供。
- 同版本规则不同会返回 `ErrScheduleConflict`，这次启动中的所有计划变更一起回滚。重复发布相同规则不会重置下次执行时间。
- 变更保留在途任务，已到期的计划按新规则判断是否补跑。要恢复 08:00，发布版本 3 并改回原表达式。只回退应用镜像不会降低计划版本。

## 一次性任务和执行历史

注册任务时省略 `Cron` 即可只接收一次性任务。有 Cron 的处理函数也可以单独调用。以下片段使用已注册的 `s`。

```go
id, err := s.Enqueue(ctx, ticklease.Request{
    Job: "daily.check",
    Key: "manual-20261220-01",
})
if err != nil {
    return err
}
run, err := s.GetRun(ctx, id)
if err != nil {
    return err
}
attempts, err := s.Attempts(ctx, id)
if err != nil {
    return err
}
slog.Info("run", "status", run.Status, "attempts", len(attempts))
```

- `Enqueue(ctx, req)` 和 `EnqueueTx(ctx, tx, req)` 都按任务名和业务键去重。相同请求返回已有 ID，即使任务已经完成。
- `Payload` 上限为 `ticklease.MaxPayloadBytes`（49,149 字节）。
  参数字节不同，或显式传入的 `At` 与原计划相差至少一个 Unix 毫秒刻度，均返回 `ErrConflict`。省略时间不会修改已有计划。
- `EnqueueTx` 使用 `ticklease.SQLTx(tx)` 包装 `*sql.Tx`，使用 `postgres.Tx(tx)` 包装原生 `pgx.Tx`。必须与调度器指向同一数据库，由应用提交或回滚。任务去重不涵盖同一事务里的其他业务写入。
  MySQL 事务至少使用 `READ COMMITTED`（读已提交），建议在事务末尾入队，减少并发同键写入的锁等待。
  见[订单到期处理](example_test.go)和 [sqlx、GORM 示例](examples/web/integration_test.go)。
- `Runs(ctx, name, limit)` 按计划时间倒序列出最近的运行，`limit` 范围为 1 至 1000。
  `Attempts` 按尝试次数正序返回。
  运行状态为 `StatusPending`、`StatusRunning`、`StatusSucceeded` 或 `StatusFailed`。
  尝试记录另有 `StatusExpired`，表示租约过期且业务结果未知。
- `Permanent(err)` 表示无需再试。普通错误、超时和处理函数内的 panic 均受尝试上限约束。
- 人工补跑用新的业务键创建一条新运行。保留原运行和每次失败记录。重放前先确认下游结果，尤其是执行结果未知的过期任务。

普通 `Enqueue` 成功后会唤醒本实例。有积压时，执行名额释放后继续领取。其他实例提交的任务和 `EnqueueTx` 提交的任务通过 PostgreSQL 通知或轮询发现。

## 默认行为

| 配置 | 默认值 | 约定 |
| --- | --- | --- |
| `PollInterval` | 1 秒 | MySQL、关闭通知或监听降级时的检查间隔 |
| `DisableNotify` | false | PostgreSQL 设为 true 同时关闭发送和监听 |
| `Concurrency` | 4 | 每个进程的处理函数并发上限 |
| `Lease` | 30 秒 | 最短 300 毫秒，约每三分之一租期续租一次 |
| `TablePrefix` | 空字符串 | 默认 `tl_*`，例如 `orders` 对应 `orders_tl_*` |
| `WorkerID` | 自动生成 | 用于追踪，允许显式设置 |
| `MaxAttempts` | 3 | 含首次领取，设为 1 可关闭重试 |
| `RetryDelay` | 1 秒 | 每次失败或发现过期后等待的固定时间 |
| `Timeout` | 5 分钟 | 单次尝试的上下文时限，处理函数须响应取消 |
| `CronMaxLateness` | 0 | 仅用于周期计划，0 不限制补跑，正数须为整毫秒 |
| `TimeZone` | UTC | 推荐明确指定 IANA 时区，例如 `Asia/Shanghai` |

Cron 支持标准五段表达式和 `@every 10s` 等描述符。只允许整秒间隔。服务首次启动从下一个计划时间开始。默认把错过的时间点合并为最早的一期。同一周期任务在前一期结束前暂缓生成下一期。一次性任务各自独立。

### 限制过期补跑

```go
job.Cron = "* * * * *"
job.CronMaxLateness = 15 * time.Second
job.ScheduleVersion = 2 // 修改已有规则时递增
```

启动、数据库恢复和运行中都以写库时间判断。假设从 10:00 开始错过每分钟的计划，10:05:08 恢复时只生成 10:05 的运行。如果到 10:05:20 才恢复，则直接等到 10:06。恰好迟到 15 秒仍允许生成。窗口内有多期时合并为最早的合格一期，后续继续按原计划执行。

上限约束生成运行的时刻。已经入队的运行仍可能因并发限制晚些开始，重试、租约接管和一次性任务也不会被此设置丢弃。请为调度延迟预留余量，特别是使用轮询时。

有夏令时的时区按当地时钟匹配。春季跳过的时间没有对应运行。秋季回拨时，同一个当地时间可能对应两个不同的执行时刻和运行 ID。每天只应生效一次的业务还需按当地日期去重。

## 验证

```sh
go vet ./...
go test -race ./...
(cd examples/web && go test -race ./...)
# 先将 MYSQL_DSN 和 POSTGRES_DSN 指向两个独立的临时测试库
(cd integration && go test -race -count=1 -v ./...)
```

驱动与示例各有独立的 Go 模块。未设置连接串时，相应数据库的测试会跳过。集成测试会创建表和随机名称的任务，保留执行历史供排查。

**数据库兼容性。** [集成测试](integration/README.md) 覆盖 MySQL 8.0 至 8.4 和 PostgreSQL 15 至 19。
日常 CI 在 Go 1.25.x 和当前稳定版上测试 MySQL 8.4 与 PostgreSQL 19。发布前运行完整的 10 组矩阵，并校验实际数据库版本。

更详细的时间线、状态转换、重复执行、事务边界、时钟要求和运维限制见 [DESIGN.md](DESIGN.md)。
