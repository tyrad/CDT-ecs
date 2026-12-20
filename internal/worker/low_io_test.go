package worker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/clawpai/CDT-ecs/internal/app"
	"github.com/clawpai/CDT-ecs/internal/store"
)

type lowIOCloud struct {
	fakeCloud
	samples int
	gb      float64
}

func (c *lowIOCloud) CurrentMonthTraffic(_ context.Context, _, _ string, _, end int64) (float64, int64, int, error) {
	c.samples++
	return c.gb * (1 << 30), end, 1, nil
}

func TestNASMonitorWrites(t *testing.T) {
	for _, low := range []bool{false, true} {
		t.Run(fmt.Sprint(low), func(t *testing.T) {
			dir := t.TempDir()
			st, err := store.OpenWithLowIO(dir, low)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			today := app.BillingNow(time.Now())
			now := time.Date(today.Year(), today.Month(), 11, 8, 0, 0, 0, app.BeijingLocation)
			must(st.UpsertAccount(app.Account{ID: 1, AccessKeyID: "local-test", RegionID: "cn-hongkong", InstanceID: "i-test", MaxTraffic: 100,
				InstanceStatus: "Running", HealthStatus: "ok", TrafficAPIStatus: "ok", TrafficBillingMonth: now.Format("2006-01")}))
			_, err = st.SaveKeepalive(app.KeepaliveRule{AccountID: 1, Enabled: true, StartTime: "05:00", EndTime: "01:00"})
			must(err)
			c := &lowIOCloud{fakeCloud: fakeCloud{describeStatus: "Running"}}
			w := Worker{Store: st, Cloud: c}
			poll := func() {
				a, err := st.Account(1, false)
				must(err)
				must(st.SetSetting("monitor_started", fmt.Sprint(now.Unix())))
				w.processMonitorAccount(t.Context(), *a, now, 95, "stop_and_notify", "KeepCharging", false, false, 60)
				w.finishCycle(t.Context(), now, time.Minute)
				if st.Observation(1).LastGood != now.Unix() || st.GetSetting("cycle_bad", "") != "0" {
					t.Fatal("monitor lost fresh data")
				}
			}
			wal := func() int64 {
				info, err := os.Stat(filepath.Join(dir, "data.sqlite-wal"))
				must(err)
				return info.Size()
			}
			poll()
			must(st.FlushSamples())
			_, err = st.DB.Exec("PRAGMA wal_autocheckpoint=0")
			must(err)
			_, err = st.DB.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
			must(err)
			for i := 1; i <= 120; i++ {
				now = now.Add(time.Minute)
				c.gb = float64(i) / 10
				poll()
			}
			if c.samples != 121 {
				t.Fatalf("CMS samples %d", c.samples)
			}
			a, err := st.Account(1, false)
			must(err)
			if a.TrafficUsed != 12 || a.LastSeenAt != now.Unix() || st.Observation(1).Runtime != 7200 {
				t.Fatalf("live usage=%f seen=%d runtime=%d", a.TrafficUsed, a.LastSeenAt, st.Observation(1).Runtime)
			}
			before := wal()
			must(st.FlushSamples())
			after := wal()
			t.Logf("120 polls WAL bytes: before checkpoint %d, after %d", before, after)
			if low && (before != 0 || after == 0) || !low && before == 0 {
				t.Fatal("unexpected WAL growth")
			}
			var count int
			must(st.DB.QueryRow("SELECT COUNT(*) FROM traffic_hourly").Scan(&count))
			if count != 3 {
				t.Fatalf("expected 3 hours, got %d", count)
			}
			if low {
				// An independent official reading confirms the threshold crossing.
				now = now.Add(time.Minute)
				c.gb, c.cdtTraffic = 98, 98
				poll()
				if c.stopped != 1 {
					t.Fatalf("protection stops %d", c.stopped)
				}
				var gb float64
				must(st.DB.QueryRow("SELECT traffic_used FROM accounts WHERE id=1").Scan(&gb))
				if gb != 98 {
					t.Fatalf("durable threshold reading %f", gb)
				}
			}
		})
	}
}

func TestNASCheckpointTimer(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s, err := store.OpenWithLowIO(dir, true)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		w := Worker{Store: s}
		if w.inventoryInterval() != time.Hour {
			t.Fatal("inventory cadence")
		}
		go w.runCheckpoints(ctx)
		synctest.Wait()
		if err := s.SetSetting("cycle_good", "123"); err != nil {
			t.Fatal(err)
		}
		check := func(want int) {
			t.Helper()
			synctest.Wait()
			var got int
			if err := s.DB.QueryRow("SELECT count(*) FROM settings WHERE key='cycle_good'").Scan(&got); err != nil || got != want {
				t.Fatalf("got %d want %d: %v", got, want, err)
			}
		}
		time.Sleep(119 * time.Minute)
		check(0)
		if _, err := s.DB.Exec("CREATE TRIGGER fail_timer BEFORE INSERT ON settings BEGIN SELECT RAISE(ABORT,'test fault'); END"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		check(0)
		if _, err := s.DB.Exec("DROP TRIGGER fail_timer"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		check(1)
		cancel()
		synctest.Wait()
	})
}
