-- =============================================================================
-- FRC Telemetry Streamer -- Phase 4 Database Schema (PostgreSQL)
-- =============================================================================
-- Translated from the SQLite schema per that file's own dialect notes, plus
-- three deviations from a literal keyword swap (see accompanying explanation):
--   1. INTEGER PRIMARY KEY  -> BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
--   2. timestamp_ms columns -> BIGINT, not INTEGER (epoch-ms overflows int4)
--   3. is_brownout          -> native BOOLEAN, not INTEGER CHECK (0,1)
--   4. *_utc / created_at   -> native TIMESTAMPTZ, not TEXT
--   5. motors_json          -> JSONB, not TEXT
--   6. STRICT and PRAGMA foreign_keys removed (no equivalent needed)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Table: matches
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS matches (
    match_id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_key           TEXT NOT NULL,                     -- e.g. '2026mnmi' (TBA-style event code)
    match_type           TEXT NOT NULL CHECK (match_type IN ('practice', 'qualification', 'playoff')),
    match_number         INTEGER NOT NULL CHECK (match_number > 0),
    set_number            INTEGER NOT NULL DEFAULT 1 CHECK (set_number > 0),  -- playoff set number (qual = always 1)

    -- Alliance rosters. Denormalized on purpose: a match always has exactly
    -- 3 red + 3 blue teams, and this table is read far more than written,
    -- so a join-free 6-column layout is both simpler and faster than a
    -- separate match_teams junction table for this access pattern.
    red_1_team           INTEGER NOT NULL,
    red_2_team           INTEGER NOT NULL,
    red_3_team           INTEGER NOT NULL,
    blue_1_team          INTEGER NOT NULL,
    blue_2_team          INTEGER NOT NULL,
    blue_3_team          INTEGER NOT NULL,

    scheduled_start_utc  TIMESTAMPTZ,                       -- null until scheduled
    actual_start_utc     TIMESTAMPTZ,                       -- set when first telemetry frame arrives
    actual_end_utc       TIMESTAMPTZ,                       -- set on match-end signal

    status                TEXT NOT NULL DEFAULT 'scheduled'
                              CHECK (status IN ('scheduled', 'in_progress', 'completed', 'aborted')),

    red_score             INTEGER,
    blue_score            INTEGER,

    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (event_key, match_type, match_number, set_number)
);

-- Fast lookup of "all matches at this event" and "this specific match".
CREATE INDEX IF NOT EXISTS idx_matches_event_key
    ON matches (event_key);

CREATE INDEX IF NOT EXISTS idx_matches_event_type_number
    ON matches (event_key, match_type, match_number);

-- Fast lookup of "every match a given team played" -- one index per alliance
-- slot column so a scouting query can UNION across all six without a scan.
CREATE INDEX IF NOT EXISTS idx_matches_red_1 ON matches (red_1_team);
CREATE INDEX IF NOT EXISTS idx_matches_red_2 ON matches (red_2_team);
CREATE INDEX IF NOT EXISTS idx_matches_red_3 ON matches (red_3_team);
CREATE INDEX IF NOT EXISTS idx_matches_blue_1 ON matches (blue_1_team);
CREATE INDEX IF NOT EXISTS idx_matches_blue_2 ON matches (blue_2_team);
CREATE INDEX IF NOT EXISTS idx_matches_blue_3 ON matches (blue_3_team);

CREATE INDEX IF NOT EXISTS idx_matches_status
    ON matches (status)
    WHERE status = 'in_progress';   -- partial index: only ever a handful of live matches at once


-- -----------------------------------------------------------------------------
-- Table: robot_hardware_state
-- The primary 50Hz time-series table. One row per robot per 20ms tick:
-- drivetrain motor state, gyro, and power distribution readings.
--
-- Motors are stored as a JSONB array of per-motor readings rather than fixed
-- columns (fl_rpm, fr_rpm, ...) because drivetrain motor count/layout is not
-- fixed across FRC seasons or robots (swerve = 8 motors, WCD = 4, etc.).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS robot_hardware_state (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_id              BIGINT NOT NULL REFERENCES matches (match_id) ON DELETE CASCADE,
    team_number           INTEGER NOT NULL CHECK (team_number BETWEEN 1 AND 9999),
    alliance              TEXT NOT NULL CHECK (alliance IN ('red', 'blue')),

    sequence_num          INTEGER NOT NULL CHECK (sequence_num >= 0),  -- monotonic per (match_id, team_number)
    match_elapsed_ms      INTEGER NOT NULL CHECK (match_elapsed_ms BETWEEN 0 AND 155000),
    timestamp_ms          BIGINT NOT NULL CHECK (timestamp_ms > 0),   -- robot-side capture time, Unix epoch ms

    -- Power Distribution Panel/Hub
    battery_voltage        DOUBLE PRECISION NOT NULL CHECK (battery_voltage BETWEEN 0.0 AND 16.0),
    total_current_amps     DOUBLE PRECISION NOT NULL CHECK (total_current_amps BETWEEN 0.0 AND 240.0),
    is_brownout             BOOLEAN NOT NULL DEFAULT FALSE,

    -- Gyro / IMU
    gyro_heading_deg        DOUBLE PRECISION NOT NULL CHECK (gyro_heading_deg BETWEEN -360.0 AND 360.0),
    gyro_pitch_deg           DOUBLE PRECISION NOT NULL CHECK (gyro_pitch_deg BETWEEN -180.0 AND 180.0),
    gyro_roll_deg             DOUBLE PRECISION NOT NULL CHECK (gyro_roll_deg BETWEEN -180.0 AND 180.0),
    gyro_angular_velocity_dps DOUBLE PRECISION NOT NULL CHECK (gyro_angular_velocity_dps BETWEEN -2000.0 AND 2000.0),

    -- Per-motor readings: JSON array of
    --   {"motor_id": str, "can_id": int, "rpm": float, "percent_output": float,
    --    "current_amps": float, "temperature_c": float}
    motors_json              JSONB NOT NULL DEFAULT '[]',

    created_at                TIMESTAMPTZ NOT NULL DEFAULT now(),

    UNIQUE (match_id, team_number, sequence_num)
);

-- The hot-path index: "give me all frames for this robot in this match, in
-- order" -- what both the live dashboard replay and the batch-writer's
-- ordering guarantees depend on.
CREATE INDEX IF NOT EXISTS idx_hw_match_team_seq
    ON robot_hardware_state (match_id, team_number, sequence_num);

-- Time-range queries ("what happened between t=30s and t=45s") use
-- match_elapsed_ms rather than wall-clock timestamp_ms.
CREATE INDEX IF NOT EXISTS idx_hw_match_elapsed
    ON robot_hardware_state (match_id, match_elapsed_ms);

-- Cross-match analytics for a given team, e.g. "this team's battery voltage
-- trend across the whole event."
CREATE INDEX IF NOT EXISTS idx_hw_team_match
    ON robot_hardware_state (team_number, match_id);

-- Sparse index for anomaly queries -- brownouts are rare, so this partial
-- index stays tiny and fast even across a full event's worth of telemetry.
CREATE INDEX IF NOT EXISTS idx_hw_brownouts
    ON robot_hardware_state (match_id, team_number, match_elapsed_ms)
    WHERE is_brownout;


-- -----------------------------------------------------------------------------
-- Table: vision_targets
-- AprilTag detections from the robot's coprocessor (e.g. PhotonVision /
-- Limelight), one row per detected tag per frame. A single hardware frame
-- (robot_hardware_state row) can have zero, one, or many corresponding
-- vision_targets rows (0..N tags visible simultaneously), hence the
-- separate table rather than folding this into robot_hardware_state.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS vision_targets (
    id                     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_id               BIGINT NOT NULL REFERENCES matches (match_id) ON DELETE CASCADE,
    team_number            INTEGER NOT NULL CHECK (team_number BETWEEN 1 AND 9999),

    sequence_num           INTEGER NOT NULL CHECK (sequence_num >= 0),  -- correlates to robot_hardware_state.sequence_num
    match_elapsed_ms       INTEGER NOT NULL CHECK (match_elapsed_ms BETWEEN 0 AND 155000),
    timestamp_ms            BIGINT NOT NULL CHECK (timestamp_ms > 0),

    tag_id                   INTEGER NOT NULL CHECK (tag_id BETWEEN 1 AND 587),  -- 36h11 family ID space

    -- 3D pose of the tag relative to the robot/camera, meters + quaternion
    translation_x_m          DOUBLE PRECISION NOT NULL,
    translation_y_m          DOUBLE PRECISION NOT NULL,
    translation_z_m          DOUBLE PRECISION NOT NULL,
    rotation_w                DOUBLE PRECISION NOT NULL,
    rotation_x                DOUBLE PRECISION NOT NULL,
    rotation_y                DOUBLE PRECISION NOT NULL,
    rotation_z                DOUBLE PRECISION NOT NULL,

    distance_m                DOUBLE PRECISION NOT NULL CHECK (distance_m BETWEEN 0.0 AND 30.0),
    ambiguity                  DOUBLE PRECISION NOT NULL CHECK (ambiguity BETWEEN 0.0 AND 1.0),
    capture_latency_ms         DOUBLE PRECISION NOT NULL CHECK (capture_latency_ms BETWEEN 0.0 AND 1000.0),

    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),

    FOREIGN KEY (match_id, team_number, sequence_num)
        REFERENCES robot_hardware_state (match_id, team_number, sequence_num)
        ON DELETE CASCADE
);

-- NOTE: the composite FK above requires a UNIQUE constraint on the referenced
-- columns in robot_hardware_state, which UNIQUE(match_id, team_number,
-- sequence_num) on that table already provides.

CREATE INDEX IF NOT EXISTS idx_vision_match_team_seq
    ON vision_targets (match_id, team_number, sequence_num);

CREATE INDEX IF NOT EXISTS idx_vision_match_elapsed
    ON vision_targets (match_id, match_elapsed_ms);

-- "Which frames saw tag #7" -- used for field-position reconstruction and
-- for scouting which teams consistently line up on a given scoring element.
CREATE INDEX IF NOT EXISTS idx_vision_tag_id
    ON vision_targets (tag_id, match_id);

-- Sparse index for filtering out unreliable pose estimates fast.
CREATE INDEX IF NOT EXISTS idx_vision_high_ambiguity
    ON vision_targets (match_id, tag_id)
    WHERE ambiguity > 0.2;