# 在 Go HTTP 服务中运行定时任务

每个进程都启动一个调度器，每秒轮询一次，按同一份计划每 10 秒检查一次数据库连接。每次检查限时 3 秒，最多执行 3 次，含首次执行。重复检查不会改动业务数据。

## 启动

使用 Go 1.25 或更高版本。在 `examples/web` 目录执行以下命令。先通过环境变量设置 `MYSQL_DSN` 或 `POSTGRES_DSN`，两者选一，指向已创建的测试数据库。

- MySQL 示例为 `MYSQL_DSN=user@tcp(127.0.0.1:3306)/ticklease`。
- PostgreSQL 示例为 `POSTGRES_DSN=postgres://user@127.0.0.1:5432/ticklease`。

```sh
go build -o /tmp/ticklease-web .
/tmp/ticklease-web -migrate
/tmp/ticklease-web -port 8080
```

迁移命令单独运行一次，执行账号需要建表权限。服务启动时不会自动迁移。等 10 秒左右，再从同一台机器访问最近 20 次运行记录。

```sh
curl -fsS http://127.0.0.1:8080/runs
```

在另一终端使用相同的数据库配置运行 `/tmp/ticklease-web -port 8081`。两个实例共享执行记录，按计划时间去重。可以对照两边的日志检查每一期由哪个进程执行。

## 服务边界

- 只读接口绑定本机回环地址，省略任务参数和原始错误。对外提供接口前请接入应用的鉴权。
- 调度器初始化成功后才监听 HTTP。按 Ctrl+C 或发送 SIGTERM 后停止领取，同时关闭 HTTP 服务。等待 10 秒后取消仍在运行的任务。
- 写入外部系统时用 `task.RunID` 作为幂等键。进程可能在外部写入成功后、回写任务结果前退出，接管者会再次尝试同一期任务。
