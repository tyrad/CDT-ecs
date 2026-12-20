package store

import (
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/clawpai/CDT-ecs/internal/app"
)

func requireNAS(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestNASCheckpointRestart(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenWithLowIO(dir, true)
	requireNAS(t, err)
	a := app.Account{ID: 1, InstanceID: "i-local", RegionID: "test", InstanceStatus: "Running"}
	requireNAS(t, st.UpsertAccount(a))
	at := time.Date(2026, 11, 30, 23, 58, 0, 0, app.BeijingLocation)
	for i := 0; i < 4; i++ {
		now := at.Add(time.Duration(i) * time.Minute)
		requireNAS(t, st.Observe(a, now, st.Observation(1)))
		requireNAS(t, st.AddTrafficHistory(1, float64(i), now))
		if i == 1 {
			requireNAS(t, st.FlushSamples())
		}
	}
	if d, ok, err := st.DailyTrafficDelta(1, at.Add(3*time.Minute)); err != nil || !ok || d != 2 {
		t.Fatalf("daily delta %v %v %v", d, ok, err)
	}
	check := func(s *Store) {
		t.Helper()
		if o := s.Observation(1); o.Runtime != 60 || o.Month != "2026-12" {
			t.Fatalf("month rollover %+v", o)
		}
		var days, runtime, observed int
		requireNAS(t, s.DB.QueryRow("SELECT count(*),sum(runtime),sum(observed) FROM "+s.HistoryDaysTable()).Scan(&days, &runtime, &observed))
		if days != 2 || runtime != 180 || observed != 180 {
			t.Fatalf("days=%d runtime=%d observed=%d", days, runtime, observed)
		}
		sample, err := s.InstanceTrafficUsage(1, a.InstanceID, "2026-12")
		requireNAS(t, err)
		if sample.TrafficBytes != 125 || sample.LastSampleMS != 300 {
			t.Fatalf("ledger %+v", sample)
		}
		if s.LastRun() != 123 || s.Settings()["last_monitor_run"] != "123" {
			t.Fatal("missing live heartbeat")
		}
		page, err := s.QueryLogs(t.Context(), LogQuery{})
		requireNAS(t, err)
		if page.LastHeartbeat == nil || page.LastHeartbeat.Message != "new" {
			t.Fatal("stale log heartbeat")
		}
	}
	_, err = st.SetInstanceTraffic(1, a.InstanceID, "2026-12", 100, 100)
	requireNAS(t, err)
	requireNAS(t, st.FlushSamples())
	_, err = st.SetInstanceTraffic(1, a.InstanceID, "2026-12", 80, 200)
	requireNAS(t, err)
	for range 2 {
		_, err = st.AddInstanceTraffic(1, a.InstanceID, "2026-12", 25, 300)
		requireNAS(t, err)
	}
	requireNAS(t, st.SetSetting("last_monitor_run", "123"))
	requireNAS(t, st.RecordHeartbeat("previous", true))
	requireNAS(t, st.RecordHeartbeat("new", true))
	check(st)
	requireNAS(t, st.Close())
	normal, err := Open(dir)
	requireNAS(t, err)
	defer normal.Close()
	check(normal)
}

func TestNASRollbackAndSafety(t *testing.T) {
	st, err := OpenWithLowIO(t.TempDir(), true)
	requireNAS(t, err)
	defer st.Close()
	a := app.Account{ID: 1, RegionID: "test", InstanceID: "i-local", InstanceStatus: "Running", HealthStatus: "ok", TrafficAPIStatus: "ok", TrafficBillingMonth: "2026-12", CloudPresence: "present"}
	requireNAS(t, st.UpsertAccount(a))
	requireNAS(t, st.SetSetting("cycle_good", "123"))
	requireNAS(t, st.SetSetting("cycle_alert", "1"))
	requireNAS(t, st.AddTrafficHistory(1, 7, time.Now()))
	_, err = st.DB.Exec("CREATE TRIGGER fail_history BEFORE INSERT ON traffic_daily BEGIN SELECT RAISE(ABORT,'test fault'); END")
	requireNAS(t, err)
	if st.FlushSamples() == nil {
		t.Fatal("expected checkpoint failure")
	}
	var count int
	requireNAS(t, st.DB.QueryRow("SELECT count(*) FROM settings WHERE key IN ('cycle_alert','cycle_good')").Scan(&count))
	if count != 1 || st.GetSetting("cycle_good", "") != "123" {
		t.Fatal("failed flush was not atomic")
	}
	b := a
	b.ProtectionSuspended = true
	if st.SaveMonitorSample(a, b) == nil {
		t.Fatal("missing history failure")
	}
	requireNAS(t, st.DB.QueryRow("SELECT protection_suspended FROM accounts WHERE id=1").Scan(&count))
	if count != 1 {
		t.Fatal("safety write blocked by failed checkpoint")
	}
	_, err = st.DB.Exec("DROP TRIGGER fail_history")
	requireNAS(t, err)
	requireNAS(t, st.FlushSamples())
	requireNAS(t, st.DB.QueryRow("SELECT count(*) FROM settings WHERE key IN ('cycle_alert','cycle_good')").Scan(&count))
	if count != 2 {
		t.Fatal("retry lost staged rows")
	}
	requireNAS(t, st.RecordHeartbeat("normal", true))
	requireNAS(t, st.RecordHeartbeat("bad", false))
	requireNAS(t, st.FlushSamples())
	page, err := st.QueryLogs(t.Context(), LogQuery{})
	requireNAS(t, err)
	if page.LastHeartbeat == nil || page.LastHeartbeat.Message != "bad" {
		t.Fatal("old heartbeat masked an error")
	}
}

func TestNASBackupAndDelete(t *testing.T) {
	st, err := OpenWithLowIO(t.TempDir(), true)
	requireNAS(t, err)
	defer st.Close()
	a := app.Account{ID: 1, InstanceID: "i-local", RegionID: "test", InstanceStatus: "Running"}
	requireNAS(t, st.UpsertAccount(a))
	requireNAS(t, st.AddTrafficHistory(1, 7, time.Now()))
	path := filepath.Join(t.TempDir(), "snapshot.sqlite")
	requireNAS(t, st.Snapshot(path))
	requireNAS(t, st.AddTrafficHistory(1, 9, time.Now()))
	requireNAS(t, st.RestoreSnapshot(path, st.EncryptionKey()))
	var total float64
	requireNAS(t, st.DB.QueryRow("SELECT traffic FROM "+st.TrafficDailyTable()).Scan(&total))
	if total != 7 {
		t.Fatalf("backup or restore lost snapshot boundary: %v", total)
	}
	requireNAS(t, st.AddTrafficHistory(1, 10, time.Now()))
	requireNAS(t, st.Observe(a, time.Now(), Observation{}))
	requireNAS(t, st.DeleteInstanceData(1))
	requireNAS(t, st.FlushSamples())
	var n int
	requireNAS(t, st.DB.QueryRow("SELECT (SELECT count(*) FROM traffic_daily)+(SELECT count(*) FROM cdt_live)").Scan(&n))
	if n != 0 {
		t.Fatal("resurrected deleted data")
	}
	requireNAS(t, st.DB.QueryRow("SELECT total FROM history_days WHERE archived=1").Scan(&total))
	if total != 10 {
		t.Fatal("archive missed latest total")
	}
}

func TestNASConcurrentCheckpoint(t *testing.T) {
	st, err := OpenWithLowIO(t.TempDir(), true)
	requireNAS(t, err)
	defer st.Close()
	var wg sync.WaitGroup
	for id := int64(1); id <= 3; id++ {
		wg.Go(func() {
			for n := int64(1); n <= 20; n++ {
				if _, err := st.AddInstanceTraffic(id, "i-test", "2026-12", 1, n); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range 8 {
			if err := st.FlushSamples(); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Wait()
	requireNAS(t, st.FlushSamples())
	var count int
	requireNAS(t, st.DB.QueryRow("SELECT count(*) FROM instance_traffic_usage WHERE last_sample_ms=20 AND traffic_bytes=20").Scan(&count))
	if count != 3 {
		t.Fatal("lost updates during checkpoint")
	}
}

func TestNASKeepaliveRuntime(t *testing.T) {
	s, err := OpenWithLowIO(t.TempDir(), true)
	requireNAS(t, err)
	defer s.Close()
	requireNAS(t, s.UpsertAccount(app.Account{ID: 1, InstanceID: "i-local", RegionID: "test"}))
	_, err = s.SaveKeepalive(app.KeepaliveRule{AccountID: 1, Enabled: true})
	requireNAS(t, err)
	check := func(live, durable, start, stop int64) {
		t.Helper()
		one, err := s.GetKeepalive(1)
		requireNAS(t, err)
		list, err := s.ListKeepalives()
		requireNAS(t, err)
		var at, on, off int64
		requireNAS(t, s.DB.QueryRow("SELECT last_check_at,last_start_at,last_stop_at FROM keepalives WHERE account_id=1").Scan(&at, &on, &off))
		if one.LastCheckAt != live || list[1].LastCheckAt != live || at != durable || on != start || off != stop {
			t.Fatalf("live %d list %d durable %d start %d stop %d", one.LastCheckAt, list[1].LastCheckAt, at, on, off)
		}
	}
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 10, 0, 0, "running"))
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 20, 0, 0, "running"))
	check(20, 10, 0, 0)
	requireNAS(t, s.FlushSamples())
	check(20, 20, 0, 0)
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 30, 0, 0, "running"))
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 40, 0, 40, "stopped"))
	requireNAS(t, s.FlushSamples())
	check(40, 40, 0, 40)
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 50, 50, 0, "running"))
	check(50, 50, 50, 40)
	requireNAS(t, s.UpdateKeepaliveRuntime(1, 60, 0, 0, "running"))
	requireNAS(t, s.DeleteKeepalive(1))
	requireNAS(t, s.FlushSamples())
	rule, err := s.GetKeepalive(1)
	requireNAS(t, err)
	if rule != nil {
		t.Fatal("checkpoint recreated deleted keepalive")
	}
}
