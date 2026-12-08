package watch

import (
	"context"
	"os"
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

func TestOffTierIsNeverScheduled(t *testing.T) {
	w := New(Config{Intervals: map[string]time.Duration{"hot": time.Minute, "cold": -1}}, nil)
	w.push(&Name{Name: "coldname", Tier: "cold"}, time.Now().Add(-time.Hour))
	w.push(&Name{Name: "hotname", Tier: "hot"}, time.Now().Add(time.Hour))
	if got := w.q[2].Len(); got != 0 {
		t.Fatalf("cold queue has %d items, want 0 (tier is off)", got)
	}
	if p, _ := w.next(time.Now()); p != -1 {
		t.Fatalf("next picked queue %d, want nothing due", p)
	}
}

func TestKeepFiltersTheList(t *testing.T) {
	dir := t.TempDir()
	list := dir + "/watchlist.txt"
	if err := os.WriteFile(list, []byte("alpha\thot\theld\nbravo\tcold\theld\ncharlie\tcold\theld\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	w := New(Config{DataDir: dir, ListFile: list, Keep: func(name, tier string) bool { return tier == "cold" && name != "charlie" }}, nil)
	if err := w.Load(); err != nil {
		t.Fatal(err)
	}
	if len(w.names) != 1 || w.names["bravo"] == nil {
		t.Fatalf("watching %v, want only bravo", w.names)
	}
}

func TestHandedOffWaitsAndStaysQuiet(t *testing.T) {
	calls, events := 0, 0
	w := New(Config{
		Authority: func(context.Context, string, string) (Outcome, string) {
			calls++
			return OutHandedOff, "handed to the hunter"
		},
		OnEvent: func(context.Context, Event) { events++ },
		Logf:    func(string, ...any) {},
	}, nil)
	w.names["bravo"] = &Name{Name: "bravo", Tier: "cold", Occupied: true, SeenProfile: true}
	w.askAuthority(context.Background(), "bravo", "cold")
	w.askAuthority(context.Background(), "bravo", "cold") // the next check, minutes later
	if calls != 1 {
		t.Fatalf("handed off %d times, want 1 until HiddenRecheck passes", calls)
	}
	if events != 0 {
		t.Fatalf("%d alerts for a handoff, want none", events)
	}
	if n := w.names["bravo"]; !n.Occupied {
		t.Fatal("a handed-off name must stay held until the hunter decides")
	}
}
