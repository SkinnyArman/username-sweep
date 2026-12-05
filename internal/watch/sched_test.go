package watch

import (
	"testing"
	"time"
)

func TestHotBeatsColdBacklog(t *testing.T) {
	w := New(Config{Intervals: map[string]time.Duration{"hot": 30 * time.Second, "cold": 6 * time.Hour}}, nil)
	now := time.Now()
	cold := &Name{Name: "coldname", Tier: "cold"}
	hot := &Name{Name: "hotname", Tier: "hot"}
	w.names[cold.Name], w.names[hot.Name] = cold, hot
	w.push(cold, now.Add(-15*time.Minute)) // long overdue
	w.push(hot, now.Add(-1*time.Second))   // just due
	if p, _ := w.next(now); p != 0 {
		t.Fatalf("picked queue %d, want hot (0)", p)
	}
}

func TestPromotionReschedules(t *testing.T) {
	w := New(Config{Intervals: map[string]time.Duration{"hot": 30 * time.Second, "cold": 6 * time.Hour}}, nil)
	n := &Name{Name: "promoted", Tier: "cold"}
	w.names[n.Name] = n
	w.push(n, time.Now().Add(5*time.Hour))
	n.Tier = "hot"
	w.push(n, time.Now().Add(-time.Second)) // what Load does on promotion
	p, _ := w.next(time.Now())
	if p != 0 || w.q[0][0].gen != n.gen {
		t.Fatalf("promoted name not due in hot queue")
	}
	if w.q[2][0].gen == n.gen {
		t.Fatal("old cold item should be stale")
	}
}
