CREATE TABLE egress_intel (
    ip TEXT PRIMARY KEY,
    intel_json TEXT NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE TABLE egress_intel_budget (
    day TEXT PRIMARY KEY,
    used INTEGER NOT NULL
);
