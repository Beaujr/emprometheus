-- migrate:up
-- Speed up inverter settings lookups and updates.
-- Assumes state uniquely identifies one settings row.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS
    idx_inverter_settings_state
    ON inverter_settings (state);

-- Schedule lookups and upserts.
-- InsertSchedule uses ON CONFLICT (time).
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS
    idx_schedule_time
    ON schedule (time);

-- Optimization upserts and filtered queries.
-- InsertOptimization uses ON CONFLICT (optimization, time).
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS
    idx_optimization_results_optimization_time
    ON optimization_results (optimization, time);

-- Speed up time-only updates and deletes.
CREATE INDEX CONCURRENTLY IF NOT EXISTS
    idx_optimization_results_time
    ON optimization_results (time);

-- migrate:down
DROP INDEX CONCURRENTLY IF EXISTS
    idx_optimization_results_time;

DROP INDEX CONCURRENTLY IF EXISTS
    idx_optimization_results_optimization_time;

DROP INDEX CONCURRENTLY IF EXISTS
    idx_schedule_time;

DROP INDEX CONCURRENTLY IF EXISTS
    idx_inverter_settings_state;
