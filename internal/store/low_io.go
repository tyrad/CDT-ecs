package store

import (
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/clawpai/CDT-ecs/internal/app"
)

// The store already serializes SQL on one connection. Keep only the latest row
// per natural key in SQLite's memory-only TEMP schema. A checkpoint merges and
// clears those rows in one transaction; a rollback leaves the buffer intact.
// Never stage credentials, user settings, action queues or protection flags.
type sampleTable struct {
	name, keys, values string
}

var sampleTables = []sampleTable{
	{"settings", "key", "value"},
	{"cdt_live", "account_id", "data"},
	{"traffic_hourly", "account_id,recorded_at", "traffic"},
	{"traffic_daily", "account_id,recorded_at", "traffic"},
	{"history_days", "day,account_id", "region,total,runtime,observed,stopped,archived"},
	{"instance_traffic_usage", "account_id,instance_id,billing_month", "traffic_bytes,last_sample_ms,updated_at"},
	{"billing_cache", "account_id,cache_type,billing_cycle", "data,updated_at"},
	{"shared_billing_cache", "scope_key,cache_type,billing_cycle", "data,updated_at"},
}

func (t sampleTable) columns() string { return t.keys + "," + t.values }

func (t sampleTable) mergeSQL() string {
	var changes []string
	for _, v := range strings.Split(t.values, ",") {
		changes = append(changes, v+"=excluded."+v)
	}
	return "INSERT INTO " + t.name + "(" + t.columns() + ") SELECT " + t.columns() + " FROM pending_" + t.name +
		" WHERE true ON CONFLICT(" + t.keys + ") DO UPDATE SET " + strings.Join(changes, ",")
}

func (s *Store) LowIO() bool { return s.lowIO }

// SQL identifiers here and in the callers are all static, never request data.
func (s *Store) live(table string) string {
	if s.lowIO {
		return "live_" + table
	}
	return table
}
func (s *Store) pending(table string) string {
	if s.lowIO {
		return "pending_" + table
	}
	return table
}

func (s *Store) initLowIO() error {
	if _, err := s.DB.Exec(`PRAGMA temp_store=MEMORY;
        CREATE TEMP TABLE pending_accounts(account_id INTEGER PRIMARY KEY, traffic_used REAL, updated_at INTEGER, last_seen_at INTEGER);
        CREATE TEMP TABLE pending_keepalive_checks(account_id INTEGER PRIMARY KEY, checked INTEGER NOT NULL);
        CREATE TEMP VIEW live_keepalives AS
            SELECT k.account_id,k.enabled,k.start_time,k.end_time,k.start_day,k.end_day,
                COALESCE(p.checked,k.last_check_at) AS last_check_at,k.last_start_at,k.last_stop_at,k.last_note,k.updated_at
            FROM main.keepalives k LEFT JOIN pending_keepalive_checks p ON k.account_id=p.account_id;
        CREATE TEMP TRIGGER invalidate_keepalive AFTER UPDATE ON main.keepalives
            BEGIN DELETE FROM pending_keepalive_checks WHERE account_id=OLD.account_id; END;
        CREATE TEMP TRIGGER discard_keepalive AFTER DELETE ON main.keepalives
            BEGIN DELETE FROM pending_keepalive_checks WHERE account_id=OLD.account_id; END;
        CREATE TEMP TABLE pending_heartbeat(id INTEGER PRIMARY KEY, message TEXT, created_at INTEGER);
        CREATE TEMP TRIGGER invalidate_reading AFTER UPDATE OF traffic_used,traffic_billing_month,updated_at,last_seen_at,instance_status,instance_id,region_id,access_key_id,group_key,is_deleted,cloud_presence ON main.accounts
        BEGIN DELETE FROM pending_accounts WHERE account_id=OLD.id; END;`); err != nil {
		return err
	}
	cleanup := "DELETE FROM pending_accounts WHERE account_id=OLD.id;"
	for _, t := range sampleTables {
		var match []string
		for _, k := range strings.Split(t.keys, ",") {
			match = append(match, "p."+k+"=d."+k)
		}
		// history_days gets explicit defaults when a new day is staged.
		q := "CREATE TEMP TABLE pending_" + t.name + " AS SELECT " + t.columns() + " FROM main." + t.name + " WHERE 0;" +
			"CREATE UNIQUE INDEX temp.pending_" + t.name + "_key ON pending_" + t.name + "(" + t.keys + ");" +
			"CREATE TEMP VIEW live_" + t.name + " AS SELECT * FROM pending_" + t.name + " UNION ALL SELECT " + t.columns() +
			" FROM main." + t.name + " d WHERE NOT EXISTS(SELECT 1 FROM pending_" + t.name + " p WHERE " + strings.Join(match, " AND ") + ");"
		if _, err := s.DB.Exec(q); err != nil {
			return fmt.Errorf("prepare %s: %w", t.name, err)
		}
		if strings.Contains(t.keys, "account_id") {
			cleanup += "DELETE FROM pending_" + t.name + " WHERE account_id=OLD.id;"
		}
	}
	_, err := s.DB.Exec("CREATE TEMP TRIGGER discard_samples AFTER DELETE ON main.accounts BEGIN " + cleanup + " END;")
	return err
}

func (s *Store) FlushSamples() error {
	if !s.lowIO {
		return nil
	}
	tx, err := s.DB.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = s.flushSamples(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) flushSamples(tx *sql.Tx) error {
	if !s.lowIO {
		return nil
	}
	for _, t := range sampleTables {
		if _, err := tx.Exec(t.mergeSQL() + "; DELETE FROM pending_" + t.name); err != nil {
			return fmt.Errorf("checkpoint %s: %w", t.name, err)
		}
	}
	// UPDATE FROM materializes the matched rows before invalidate_reading runs.
	_, err := tx.Exec(`UPDATE accounts SET traffic_used=p.traffic_used,updated_at=p.updated_at,last_seen_at=p.last_seen_at
        FROM pending_accounts p WHERE accounts.id=p.account_id AND accounts.is_deleted=0;
        DELETE FROM pending_accounts;
        UPDATE keepalives SET last_check_at=p.checked FROM pending_keepalive_checks p WHERE keepalives.account_id=p.account_id;
        DELETE FROM pending_keepalive_checks;
        INSERT INTO logs(type,message,created_at) SELECT 'heartbeat',message,created_at FROM pending_heartbeat;
        DELETE FROM pending_heartbeat;`)
	return err
}

// Only a stable, healthy monitor pass can defer these three scalar fields.
// The original guarded SaveObservation handles every other change immediately.
func (s *Store) SaveMonitorSample(before, after app.Account) error {
	if s.lowIO && !after.ProtectionSuspended && after.HealthStatus == "ok" && after.TrafficAPIStatus == "ok" &&
		(after.InstanceStatus == "Running" || after.InstanceStatus == "Stopped") {
		before.TrafficUsed, before.UpdatedAt, before.LastSeenAt = after.TrafficUsed, after.UpdatedAt, after.LastSeenAt
		if before == after {
			_, err := s.DB.Exec(`INSERT OR REPLACE INTO pending_accounts
                SELECT id,?,?,? FROM accounts WHERE id=? AND access_key_id=? AND region_id=? AND instance_id=? AND group_key=?
                AND is_deleted=0 AND instance_status=? AND traffic_billing_month=? AND cloud_presence='present'
                AND COALESCE(last_seen_at,0)<=? AND COALESCE(updated_at,0)<=?
                AND NOT EXISTS(SELECT 1 FROM pending_accounts WHERE account_id=accounts.id AND last_seen_at>?)`,
				after.TrafficUsed, after.UpdatedAt, after.LastSeenAt, after.ID, after.AccessKeyID, after.RegionID,
				after.InstanceID, after.GroupKey, after.InstanceStatus, after.TrafficBillingMonth, after.LastSeenAt, after.UpdatedAt, after.LastSeenAt)
			return err
		}
	}
	return s.SaveObservation(after)
}

func (s *Store) accountColumns() string {
	if !s.lowIO {
		return accountSelectColumns
	}
	cols := accountSelectColumns
	for _, name := range []string{"traffic_used", "updated_at", "last_seen_at"} {
		cols = strings.Replace(cols, "COALESCE("+name+",0)", "COALESCE((SELECT "+name+" FROM pending_accounts WHERE account_id=accounts.id),"+name+",0)", 1)
	}
	return cols
}

// Copy the durable row once so adding runtime and setting totals in either
// order preserves the other fields, including at the midnight boundary.
func (s *Store) stageDay(tx *sql.Tx, id int64, day string) error {
	if !s.lowIO {
		return nil
	}
	_, err := tx.Exec(`INSERT OR IGNORE INTO pending_history_days
        SELECT day,account_id,region,total,runtime,observed,stopped,archived FROM history_days WHERE day=? AND account_id=?`, day, id)
	return err
}

func (s *Store) RecordHeartbeat(message string, healthy bool) error {
	if !s.lowIO || !healthy {
		if s.lowIO {
			// A previous healthy sample must never appear newer than an error.
			if _, err := s.DB.Exec("DELETE FROM pending_heartbeat"); err != nil {
				return err
			}
		}
		_, err := s.DB.Exec("INSERT INTO logs(type,message,created_at) VALUES('heartbeat',?,?)", app.RedactLogMessage(message), time.Now().Unix())
		return err
	}
	_, err := s.DB.Exec("INSERT OR REPLACE INTO pending_heartbeat VALUES(1,?,?)", app.RedactLogMessage(message), time.Now().Unix())
	return err
}

// Used by the historical reports that run their own SQL joins.
func (s *Store) HistoryDaysTable() string  { return s.live("history_days") }
func (s *Store) TrafficDailyTable() string { return s.live("traffic_daily") }
