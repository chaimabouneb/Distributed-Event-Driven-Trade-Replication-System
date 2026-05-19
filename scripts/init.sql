-- FinPulse — Initialisation PostgreSQL
-- Tables append-only (Audit Trail — IAuditRepository)

CREATE TABLE IF NOT EXISTS order_audit (
    id           BIGSERIAL PRIMARY KEY,
    order_id     TEXT NOT NULL,
    instrument_id TEXT NOT NULL,
    action       TEXT NOT NULL,
    quantity     NUMERIC NOT NULL,
    risk_score   NUMERIC,
    status       TEXT NOT NULL,
    timestamp_ms BIGINT NOT NULL,
    expert_id    TEXT,
    follower_id  TEXT,
    worker_id    INT,
    exchange     TEXT,
    inserted_at  TIMESTAMPTZ DEFAULT NOW()
);
-- Append-only : pas de UPDATE/DELETE autorisés par policy
CREATE RULE no_update_order_audit AS ON UPDATE TO order_audit DO INSTEAD NOTHING;
CREATE RULE no_delete_order_audit AS ON DELETE TO order_audit DO INSTEAD NOTHING;

CREATE TABLE IF NOT EXISTS event_audit (
    id          BIGSERIAL PRIMARY KEY,
    event_type  TEXT NOT NULL,
    payload     JSONB,
    timestamp_ms BIGINT NOT NULL,
    inserted_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE RULE no_update_event_audit AS ON UPDATE TO event_audit DO INSTEAD NOTHING;
CREATE RULE no_delete_event_audit AS ON DELETE TO event_audit DO INSTEAD NOTHING;

-- Feature flags (Config Service — persistance)
CREATE TABLE IF NOT EXISTS feature_flags (
    flag_id     TEXT PRIMARY KEY,
    nom         TEXT NOT NULL,
    valeur      TEXT NOT NULL,
    portee      TEXT DEFAULT 'global',
    modifie_par TEXT,
    timestamp_modification TIMESTAMPTZ DEFAULT NOW()
);

-- Jurisdiction rules (Regulation Repository)
CREATE TABLE IF NOT EXISTS jurisdiction_rules (
    rule_id             TEXT PRIMARY KEY,
    territory           TEXT NOT NULL,
    instrument_blacklist TEXT[],
    max_order_size      NUMERIC,
    effective_date      DATE
);

-- Seed : règle globale par défaut
INSERT INTO jurisdiction_rules VALUES
  ('GLB-001', 'global', '{}', 100000, '2025-01-01')
ON CONFLICT DO NOTHING;

-- Règle Algérie (SC-V2 : 0 code modifié, 1 entrée DB ajoutée)
INSERT INTO jurisdiction_rules VALUES
  ('DZ-001', 'DZ', '{"DOGE/USDT","SHIB/USDT","LUNA/USDT"}', 5000, '2025-06-01')
ON CONFLICT DO NOTHING;
