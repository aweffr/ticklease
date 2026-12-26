// Run against a disposable PostgreSQL with pg_stat_statements enabled.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	tl "github.com/aweffr/ticklease"
	"github.com/aweffr/ticklease/drivers/postgres"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	if len(os.Args) != 3 || !slices.Contains([]string{"idle", "latency", "burst"}, os.Args[1]) || os.Getenv("POSTGRES_DSN") == "" {
		panic("set POSTGRES_DSN and run bench idle|latency|burst <positive count>")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dsn := os.Getenv("POSTGRES_DSN")
	db, err := sql.Open("pgx", dsn)
	must(err)
	defer db.Close()
	db.SetMaxIdleConns(20)
	prefix := "bench" + strings.ToLower(rand.Text())[:8]
	defer db.Exec(fmt.Sprintf("DROP TABLE %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", prefix))
	n, err := strconv.Atoi(os.Args[2])
	must(err)
	if n <= 0 {
		panic("count must be positive")
	}
	mode := os.Args[1]
	entered := make(chan time.Time, n)
	makeNode := func() *tl.Scheduler {
		s, err := tl.New(postgres.NewSQL(db, postgres.WithListenerDSN(dsn)), tl.Config{Concurrency: 8, TablePrefix: prefix, Logger: slog.New(slog.DiscardHandler)})
		must(err)
		job := tl.Job{Name: "bench", Handler: func(context.Context, tl.Task) error { entered <- time.Now(); return nil }}
		if mode == "idle" {
			job.Cron = "@every 24h"
		}
		must(s.Register(job))
		return s
	}
	p := makeNode()
	must(p.Migrate(ctx))
	start := func() *tl.Scheduler { s := makeNode(); must(s.Start(ctx)); return s }
	enqueue := func(i int) { _, err := p.Enqueue(ctx, tl.Request{Job: "bench", Key: strconv.Itoa(i)}); must(err) }
	if mode == "idle" {
		_, err = db.Exec("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
		must(err)
		var nodes []*tl.Scheduler
		for range n {
			s := start()
			nodes = append(nodes, s)
			defer s.Shutdown(ctx)
		}
		time.Sleep(2 * time.Second)
		count := func() int {
			var x int
			must(db.QueryRow("SELECT coalesce(sum(calls),0)::int FROM pg_stat_statements WHERE query LIKE $1 OR query LIKE 'SELECT pg_notify(%'", "%"+prefix+"_tl_%").Scan(&x))
			return x
		}
		before := count()
		time.Sleep(65 * time.Second)
		calls := count() - before
		for _, s := range nodes {
			if stats := s.Stats(); stats.NotifyState != tl.NotifyHealthy || stats.ReconnectAttempts != 0 {
				panic(stats)
			}
		}
		fmt.Println(mode, n, "nodes calls/65s", calls)
		return
	}
	if mode == "burst" {
		t := time.Now()
		for i := range n {
			enqueue(i)
		}
		fmt.Println(n, "enqueue/s", float64(n)/time.Since(t).Seconds())
		t = time.Now()
		s := start()
		for range n {
			select {
			case <-entered:
			case <-ctx.Done():
				panic(ctx.Err())
			}
		}
		must(s.Shutdown(ctx))
		fmt.Println(n, "drain/s", float64(n)/time.Since(t).Seconds())
		return
	}
	worker := start()
	defer worker.Shutdown(ctx)
	time.Sleep(time.Second)
	if worker.Stats().NotifyState != tl.NotifyHealthy {
		panic("listener not healthy")
	}
	var ms []float64
	for i := range n {
		enqueue(i)
		t := time.Now()
		select {
		case got := <-entered:
			ms = append(ms, max(0, float64(got.Sub(t))/1e6))
		case <-ctx.Done():
			panic(ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	slices.Sort(ms)
	fmt.Println(n, "commit to handler ms p50/95/99", ms[(n-1)/2], ms[(95*n-1)/100], ms[(99*n-1)/100])
}
