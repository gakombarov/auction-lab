WITH expected(name, want) AS (VALUES
                                  ('max_connections',           '460'),
                                  ('shared_buffers',            '131072'),
                                  ('work_mem',                  '4096'),
                                  ('synchronous_commit',        'off'),
                                  ('deadlock_timeout',          '1000'),
                                  ('lock_timeout',              '0'),
                                  ('max_locks_per_transaction', '128'),
                                  ('shared_preload_libraries',  'pg_stat_statements'),
                                  ('track_activity_query_size', '2048')
)
SELECT e.name, e.want AS expected, s.setting AS actual
FROM expected e
         LEFT JOIN pg_settings s USING (name)
WHERE s.setting IS DISTINCT FROM e.want;