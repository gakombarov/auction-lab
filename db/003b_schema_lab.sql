CREATE TABLE IF NOT EXISTS arm_runs (
    arm_id VARCHAR(64) NOT NULL,
    run_id VARCHAR(64) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    status VARCHAR(16) NOT NULL DEFAULT 'RUNNING',
    config JSONB NOT NULL,
    env JSONB NOT NULL,
    reject_reason TEXT,
    PRIMARY KEY (arm_id, run_id)
);

CREATE TABLE IF NOT EXISTS phase_marks (
    arm_id VARCHAR(64) NOT NULL,
    run_id VARCHAR(64) NOT NULL,
    phase VARCHAR(16) NOT NULL,
    point_idx INT NOT NULL DEFAULT 0,
    target_n INT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ended_at TIMESTAMPTZ,
    measure_from TIMESTAMPTZ,
    measure_to TIMESTAMPTZ,
    details JSONB,
    PRIMARY KEY (arm_id, run_id, phase, point_idx)
);