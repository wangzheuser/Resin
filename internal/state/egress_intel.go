package state

import (
	"context"
	"encoding/json"
	"net/netip"

	"github.com/Resinat/Resin/internal/model"
)

func (r *CacheRepo) LoadEgressIntel(now int64) (map[netip.Addr]model.EgressIntel, error) {
	rows, err := r.db.Query("SELECT ip, intel_json FROM egress_intel WHERE expires_at > ?", now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[netip.Addr]model.EgressIntel)
	for rows.Next() {
		var ipText, data string
		var intel model.EgressIntel
		if err := rows.Scan(&ipText, &data); err != nil {
			return nil, err
		}
		if ip, err := netip.ParseAddr(ipText); err == nil && json.Unmarshal([]byte(data), &intel) == nil {
			result[ip.Unmap()] = intel
		}
	}
	return result, rows.Err()
}

func (r *CacheRepo) SaveEgressIntel(ctx context.Context, ip netip.Addr, intel model.EgressIntel) error {
	data, err := json.Marshal(intel)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx, `INSERT INTO egress_intel (ip, intel_json, expires_at) VALUES (?, ?, ?)
		ON CONFLICT(ip) DO UPDATE SET intel_json = excluded.intel_json, expires_at = excluded.expires_at`,
		ip.String(), string(data), intel.ExpiresAt)
	return err
}

func (r *CacheRepo) TakeEgressIntelBudget(ctx context.Context, day string, limit int) (bool, error) {
	result, err := r.db.ExecContext(ctx, `INSERT INTO egress_intel_budget (day, used) VALUES (?, 1)
		ON CONFLICT(day) DO UPDATE SET used = used + 1 WHERE used < ?`, day, limit)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (r *CacheRepo) PruneEgressIntel(ctx context.Context, now int64, day string) error {
	if _, err := r.db.ExecContext(ctx, "DELETE FROM egress_intel WHERE expires_at <= ?", now); err != nil {
		return err
	}
	_, err := r.db.ExecContext(ctx, "DELETE FROM egress_intel_budget WHERE day < ?", day)
	return err
}
