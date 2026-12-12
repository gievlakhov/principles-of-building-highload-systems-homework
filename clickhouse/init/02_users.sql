CREATE USER IF NOT EXISTS analyst_ro
IDENTIFIED WITH sha256_hash BY '0f490f1c2e9fe107faefda4fdc8e535528fbb1158168b873243b4abf6ba18570';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS
    readonly = 1,
    max_memory_usage = 2000000000 READONLY,
    max_execution_time = 30 READONLY
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
FOR INTERVAL 1 HOUR MAX queries = 100
TO analyst_ro;

GRANT SELECT ON analytics.events TO analyst_ro;
