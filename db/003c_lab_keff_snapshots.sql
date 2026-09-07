-- db/006_lab_keff_snapshots.sql
--
-- Снимки lots.bid_count на границах измерительных окон.
--
-- Зачем в БД, а не по счётчикам воркеров: Sigma n_j^2 не аддитивна между подами,
-- а KEDA меняет число подов прямо внутри Ф3. Агрегат по подам даёт R * K_eff и
-- обрывается на каждом масштабировании. lots.bid_count — единственный источник,
-- который видит объединение всех подов и от R не зависит.
--
-- Живёт в БД lab, а не auction: наблюдатель фильтрует pg_stat_activity по
-- datname='auction', служебные соединения не должны попадать в N.

CREATE SCHEMA IF NOT EXISTS lab;

CREATE TABLE IF NOT EXISTS lab.keff_snapshots (
    snapshot_id bigserial   PRIMARY KEY,
    run_id      bigint      NOT NULL,
    arm_id      text        NOT NULL,
    phase       text        NOT NULL,
    point_idx   int         NOT NULL DEFAULT 0,
    boundary    text        NOT NULL,
    taken_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    m_nominal   int         NOT NULL,
    read_id     uuid        NOT NULL,

    CONSTRAINT keff_snapshots_boundary_chk
        CHECK (boundary IN ('measure_from', 'measure_to')),
    CONSTRAINT keff_snapshots_uniq
        UNIQUE (run_id, arm_id, phase, point_idx, boundary)
);

CREATE TABLE IF NOT EXISTS lab.keff_snapshot_rows (
    snapshot_id bigint NOT NULL
        REFERENCES lab.keff_snapshots(snapshot_id) ON DELETE CASCADE,
    lot_id      bigint NOT NULL,
    bid_count   bigint NOT NULL,
    PRIMARY KEY (snapshot_id, lot_id)
);

CREATE INDEX IF NOT EXISTS keff_snapshots_arm_idx
    ON lab.keff_snapshots (run_id, arm_id, phase, point_idx);

-- Результаты оценки, чтобы валидационный отчёт арма был воспроизводим
-- без повторного пересчёта.
CREATE TABLE IF NOT EXISTS lab.keff_estimates (
    run_id         bigint      NOT NULL,
    arm_id         text        NOT NULL,
    scope          text        NOT NULL,   -- 'point' | 'arm'
    phase          text        NOT NULL,
    point_idx      int         NOT NULL DEFAULT 0,
    computed_at    timestamptz NOT NULL DEFAULT clock_timestamp(),

    m_nominal      int         NOT NULL,
    sum_n          bigint      NOT NULL,
    sum_n_sq       numeric     NOT NULL,
    distinct_keys  int         NOT NULL,

    keff_naive     double precision,
    keff_corrected double precision,
    ci_low         double precision,
    ci_high        double precision,
    defined        boolean     NOT NULL,
    note           text        NOT NULL DEFAULT '',

    PRIMARY KEY (run_id, arm_id, scope, phase, point_idx)
);
