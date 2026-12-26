package ticklease

import (
	"context"
	"crypto/rand"
	randv2 "math/rand/v2"
	"strings"
	"time"
)

const (
	healthInterval = time.Minute
	probeTimeout   = 5 * time.Second
)

// NotifyState describes the active wake-up mechanism.
type NotifyState string

const (
	NotifyDisabled NotifyState = "disabled" // MySQL or explicitly disabled
	NotifyHealthy  NotifyState = "healthy"  // verified LISTEN session
	NotifyDegraded NotifyState = "degraded" // polling until verified
)

// Stats is a point-in-time snapshot. Counters exclude health probes.
type Stats struct {
	NotifyState       NotifyState
	Notifications     uint64
	ReconnectAttempts uint64
	LastVerifiedAt    time.Time
	DegradedSince     time.Time
}

// Stats returns local statistics without contacting the database.
func (s *Scheduler) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

// Never log raw connection errors: they can contain credentials or DSNs.
func (s *Scheduler) monitor(ctx context.Context) {
	ready := s.db.bind("tl_ready")
	probe := "ticklease_probe_" + strings.ToLower(rand.Text())
	backoff := time.Second
	var lastWarn time.Time
	for ctx.Err() == nil {
		reason := s.listenOnce(ctx, ready, probe)
		if ctx.Err() != nil {
			return
		}
		now := time.Now()
		s.mu.Lock()
		wasHealthy := s.stats.NotifyState == NotifyHealthy
		if wasHealthy || s.stats.DegradedSince.IsZero() {
			s.stats.DegradedSince = now
		}
		s.stats.NotifyState = NotifyDegraded
		s.mu.Unlock()
		if wasHealthy {
			s.wake()
			backoff = time.Second
		}
		delay := max(time.Second, backoff/2+randv2.N(backoff/2))
		if wasHealthy || time.Since(lastWarn) >= time.Minute {
			s.cfg.Logger.WarnContext(ctx, "ticklease: notification mode degraded",
				"worker", s.cfg.WorkerID, "channel", ready, "reason", reason,
				"reconnect_attempts", s.Stats().ReconnectAttempts, "retry_after", delay, "poll_interval", s.cfg.PollInterval)
			lastWarn = now
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		s.mu.Lock()
		s.stats.ReconnectAttempts++
		s.mu.Unlock()
		backoff = min(30*time.Second, 2*backoff)
	}
}

// A single goroutine owns the session. Deadlines remain fixed while business
// notifications arrive so a hot channel cannot starve the health probe.
func (s *Scheduler) listenOnce(ctx context.Context, ready, probe string) string {
	connect, cancel := context.WithTimeout(ctx, probeTimeout)
	conn, err := s.listen(connect, ready, probe)
	cancel()
	if err != nil {
		return "connect_or_listen"
	}
	defer conn.Close()
	for ctx.Err() == nil {
		nonce := rand.Text()
		check, stop := context.WithTimeout(ctx, probeTimeout)
		_, err := s.db.exec(check, "SELECT pg_notify(?, ?)", probe, nonce)
		if err != nil {
			stop()
			return "probe_send"
		}
		wait := func(ctx context.Context) error {
			for ctx.Err() == nil {
				channel, payload, err := conn.Wait(ctx)
				if err != nil {
					return err
				}
				if channel == probe && payload == nonce {
					return nil
				}
				if channel == ready {
					s.mu.Lock()
					s.stats.Notifications++
					s.mu.Unlock()
					s.wake()
				}
			}
			return ctx.Err()
		}
		err = wait(check)
		stop()
		if err != nil {
			return "probe_receive"
		}
		now := time.Now()
		s.mu.Lock()
		since := s.stats.DegradedSince
		first := s.stats.NotifyState != NotifyHealthy
		s.stats.NotifyState = NotifyHealthy
		s.stats.LastVerifiedAt = now
		s.stats.DegradedSince = time.Time{}
		s.mu.Unlock()
		if first {
			s.wake() // Rescan after LISTEN has committed, including on reconnect.
			if since.IsZero() {
				s.cfg.Logger.InfoContext(ctx, "ticklease: listener ready", "worker", s.cfg.WorkerID, "channel", ready)
			} else {
				s.cfg.Logger.InfoContext(ctx, "ticklease: notification mode restored", "worker", s.cfg.WorkerID, "channel", ready, "degraded_duration", now.Sub(since))
			}
		}
		s.cfg.Logger.DebugContext(ctx, "ticklease: listener verified", "channel", ready)
		idle, stop := context.WithTimeout(ctx, healthInterval)
		err = wait(idle)
		expired := idle.Err() == context.DeadlineExceeded
		stop()
		if err != nil && !expired {
			return "disconnected"
		}
	}
	return "shutdown"
}
