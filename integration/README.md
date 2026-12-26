# 数据库兼容性验证

[GitHub Actions 运行记录](https://github.com/aweffr/ticklease/actions/workflows/test.yml) · [测试代码](scheduler_test.go) · [边界用例](edges_test.go)

## 当前验证范围

核心场景在两个数据库运行。PostgreSQL 另有[通知测试](notify_test.go)，覆盖真实断连、事务可见性、重连补扫、关闭通知和降级。

- [生命周期](edges_test.go)覆盖停机期间跨租期续租和独立进程收到退出信号后等待任务完成。
- [事务入队](enqueue_test.go)覆盖事务内重复提交、旧快照读取、并发同键提交或回滚、在途任务续租。
- [本地唤醒](wakeup_test.go)覆盖跨页积压和短任务派发，日志记录各任务开始时间。
- [计划版本](version_test.go)覆盖并发升级、冲突回滚、旧实例与新计划争用同一行、运行中更换规则和过期补跑。

[Web 示例测试](../examples/web/integration_test.go)使用相同的临时数据库，另行验证 chi、Gin、sqlx、GORM 和服务启动顺序。

## v1.1.0 的验证范围

每个数据库版本运行 16 项集成测试。除原有 14 项外，新增两项。

- [数据库时钟](clock_test.go) 在非 UTC 会话、单连接池和已开启一段时间的事务中入队。用独立连接读取数据库时间，校验入队、领取和结束时间。
- [表前缀隔离](prefix_test.go) 在同一库创建两套最长前缀的表。相同任务名、业务键和计划时刻各自执行、重试、释放计划并保留历史。测试完成后删除本次创建的随机前缀表。

## v1.0.0 实测

在 Linux amd64 上使用 Go 1.25.0 和 `-race -count=1`，连接各版本的真实数据库，执行 `SELECT VERSION()` 确认版本。
使用 [v1.0.0 的库代码](https://github.com/aweffr/ticklease/tree/v1.0.0)，驱动版本见 [go.mod](go.mod)。

| 版本线 | 本地 Go 1.25.0 | GitHub Actions 的 Go 1.25.14 和 1.27.5 |
| --- | --- | --- |
| MySQL 8.0 | 8.0.11、8.0.45 | 8.0.46 |
| MySQL 8.1 | 8.1.0 | 8.1.0 |
| MySQL 8.2 | 8.2.0 | 8.2.0 |
| MySQL 8.3 | 8.3.0 | 8.3.0 |
| MySQL 8.4 | 8.4.0、8.4.13 | 8.4.13 |
| PostgreSQL 15 | 15.0、15.20 | 15.20 |
| PostgreSQL 16 | 16.0、16.16 | 16.16 |
| PostgreSQL 17 | 17.0、17.12 | 17.12 |
| PostgreSQL 18 | 18.0、18.7 | 18.7 |
| PostgreSQL 19 | 19.0 | 19.0 |

每个服务端与 Go 版本组合均通过下列 14 项用例。
本地共 16 × 14 = 224 项。
[GitHub Actions 实测记录](https://github.com/aweffr/ticklease/actions/runs/50603123852) 共 2 × 10 × 14 = 280 项。
两轮合计覆盖 17 个不同的数据库版本。
MySQL 使用 InnoDB。
测试记录对应表中具体的补丁版本。

[与发布标签的差异](https://github.com/aweffr/ticklease/compare/v1.0.0...b53016ef278575d6b8f921c57b96cc7429ffdad2) 仅涉及测试、工作流与文档。持续测试跟随各版本线的官方镜像更新，实际服务端版本见每次工作流的摘要和集成测试日志。

## v1.0.0 测试内容

- 并发与接管共 4 项。多副本争抢同一任务，首条候选被锁住，旧实例续租失败，同名旧实例停机后迟到回写。
- 崩溃与停机共 4 项。单独进程领取后直接退出，最后一次领取后退出，停机后重启，停机期间已完成的业务返回成功。
- 调度与失败策略共 4 项。多副本周期任务，停机漏跑合并与禁止重叠，普通失败、永久失败和 panic 的重试上限，单次超时。
- 事务与启动共 2 项。事务回滚和提交可见性，缺字段时启动失败。每个数据库还会连续执行两次 `Migrate`。

## 本地复验

请使用独立的临时数据库，提供创建表、索引和临时表以及删除测试自建表的权限。连接串由环境变量注入。示例要求 MySQL 8.0 和 PostgreSQL 15，改成对应的版本线即可复测其他版本。

```sh
cd integration
TICKLEASE_EXPECT_MYSQL=8.0 TICKLEASE_EXPECT_POSTGRES=15 \
  go test -mod=readonly -race -count=1 -v ./...
```

- `MYSQL_DSN` 采用 `user:password@tcp(127.0.0.1:3306)/database` 格式。
- `POSTGRES_DSN` 采用 `postgres://user:password@127.0.0.1:5432/database` 格式。
- 本地可只提供其中一个连接串。指定 `TICKLEASE_EXPECT_MYSQL` 或 `TICKLEASE_EXPECT_POSTGRES` 后，对应库连接串缺失或服务端版本不符都会使测试失败。

[持续测试](../.github/workflows/test.yml) 使用 Go 1.25.x 和当前稳定版。每组都运行核心库、双库集成测试和 Web 示例。

- 日常推送和拉取请求使用 MySQL 8.4 和 PostgreSQL 19，共 2 组。
- 发布提交覆盖 MySQL 8.0 至 8.4 和 PostgreSQL 15 至 19，共 10 组。全部通过后才创建标签和 GitHub Release。


## 事件驱动专项验证

在 integration 目录运行。PGBOUNCER_DSN 指向同一数据库的事务池入口，POSTGRES_DSN 直连。长测试实际等待 30 秒补扫和 60 秒健康检查。断连测试只终止自己创建的监听会话。

```sh
TICKLEASE_LONG_TESTS=1 go test -race -count=1 -v -run 'TestPgBouncer|TestPostgresSafetyScan' .
go run ./bench idle 10
go run ./bench latency 300
go run ./bench burst 3000
```

用独占的临时 PostgreSQL 实例，空闲测试需预加载 pg_stat_statements 并允许创建扩展。它统计 65 秒内测试前缀的 SQL 和探测发送。延迟从生产者入队返回到消费者开始执行。积压测试先入队再启动 8 个执行槽位，等待最后一次回写提交。比较两个版本时使用同一数据库配置、相同负载和多轮交替顺序。

### Linux 故障注入

```sh
TICKLEASE_PGBIN="$(pg_config --bindir)" go test -race -count=1 -v -run '^TestPostgresFaults$' .
```

以非 root 用户执行。测试从 `TICKLEASE_PGBIN` 运行 initdb 和 pg_ctl，只对测试目录中新建的私有 Unix socket 集群执行 immediate 停库和恢复，绝不操作 POSTGRES_DSN 的服务器。测试还会对子进程发送 SIGKILL、SIGSTOP 和 SIGCONT，覆盖小于和大于两秒租期的进程暂停，核对尝试历史、接管时机、迟到结果拒绝和降级日志。
