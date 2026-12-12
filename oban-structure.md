Oban tables with `\dt`

```
List of tables
Schema |       Name        | Type  | Owner
--------+-------------------+-------+-------
public | oban_jobs         | table | irori
public | oban_peers        | table | irori
public | schema_migrations | table | irori
(3 rows)
```

`\d oban_jobs`

```
Table "public.oban_jobs"
Column    |            Type             | Collation | Nullable |                Default
--------------+-----------------------------+-----------+----------+---------------------------------------
id           | bigint                      |           | not null | nextval('oban_jobs_id_seq'::regclass)
state        | oban_job_state              |           | not null | 'available'::oban_job_state
queue        | text                        |           | not null | 'default'::text
worker       | text                        |           | not null |
args         | jsonb                       |           | not null | '{}'::jsonb
errors       | jsonb[]                     |           | not null | ARRAY[]::jsonb[]
attempt      | integer                     |           | not null | 0
max_attempts | integer                     |           | not null | 20
inserted_at  | timestamp without time zone |           | not null | timezone('UTC'::text, now())
scheduled_at | timestamp without time zone |           | not null | timezone('UTC'::text, now())
attempted_at | timestamp without time zone |           |          |
completed_at | timestamp without time zone |           |          |
attempted_by | text[]                      |           |          |
discarded_at | timestamp without time zone |           |          |
priority     | integer                     |           | not null | 0
tags         | text[]                      |           |          | ARRAY[]::text[]
meta         | jsonb                       |           |          | '{}'::jsonb
cancelled_at | timestamp without time zone |           |          |
Indexes:
"oban_jobs_pkey" PRIMARY KEY, btree (id)
"oban_jobs_args_index" gin (args)
"oban_jobs_meta_index" gin (meta)
"oban_jobs_state_cancelled_at_index" btree (state, cancelled_at)
"oban_jobs_state_discarded_at_index" btree (state, discarded_at)
"oban_jobs_state_queue_priority_scheduled_at_id_index" btree (state, queue, priority, scheduled_at, id)
Check constraints:
"attempt_range" CHECK (attempt >= 0 AND attempt <= max_attempts)
"non_negative_priority" CHECK (priority >= 0) NOT VALID
"positive_max_attempts" CHECK (max_attempts > 0)
"queue_length" CHECK (char_length(queue) > 0 AND char_length(queue) < 128)
"worker_length" CHECK (char_length(worker) > 0 AND char_length(worker) < 128)
```

Oban After `mix ecto.migrate`

```
21:59:38.131 [info] == Running 20261212144922 IroriEx.Repo.Migrations.AddObanJobsTable.up/0

21:59:38.149 [info] execute "DO $$\nBEGIN\nIF NOT EXISTS (SELECT 1 FROM pg_type\n               WHERE typname = 'oban_job_state'\n                 AND typnamespace = 'public'::regnamespace::oid) THEN\n    CREATE TYPE \"public\".oban_job_state AS ENUM (\n      'available',\n      'suspended',\n      'scheduled',\n      'executing',\n      'retryable',\n      'completed',\n      'discarded',\n      'cancelled'\n    );\n  END IF;\nEND$$;\n"

21:59:38.151 [info] create table if not exists public.oban_jobs

21:59:38.154 [info] create index if not exists public.oban_jobs_queue_index

21:59:38.155 [info] create index if not exists public.oban_jobs_state_index

21:59:38.156 [info] create index if not exists public.oban_jobs_scheduled_at_index

21:59:38.157 [info] execute "CREATE OR REPLACE FUNCTION \"public\".oban_jobs_notify() RETURNS trigger AS $$\nDECLARE\n  channel text;\n  notice json;\nBEGIN\n  IF (TG_OP = 'INSERT') THEN\n    channel = 'public.oban_insert';\n    notice = json_build_object('queue', NEW.queue, 'state', NEW.state);\n\n    -- No point triggering for a job that isn't scheduled to run now\n    IF NEW.scheduled_at IS NOT NULL AND NEW.scheduled_at > now() AT TIME ZONE 'utc' THEN\n      RETURN null;\n    END IF;\n  ELSE\n    channel = 'public.oban_update';\n    notice = json_build_object('queue', NEW.queue, 'new_state', NEW.state, 'old_state', OLD.state);\n  END IF;\n\n  PERFORM pg_notify(channel, notice::text);\n\n  RETURN NULL;\nEND;\n$$ LANGUAGE plpgsql;\n"

21:59:38.157 [info] execute "DROP TRIGGER IF EXISTS oban_notify ON \"public\".oban_jobs"

21:59:38.158 [info] trigger "oban_notify" for relation "public.oban_jobs" does not exist, skipping

21:59:38.158 [info] execute "CREATE TRIGGER oban_notify\nAFTER INSERT OR UPDATE OF state ON \"public\".oban_jobs\nFOR EACH ROW EXECUTE PROCEDURE \"public\".oban_jobs_notify();\n"

21:59:38.158 [info] drop index if exists public.oban_jobs_scheduled_at_index

21:59:38.159 [info] create index public.oban_jobs_scheduled_at_index

21:59:38.159 [info] create check constraint worker_length on table public.oban_jobs

21:59:38.160 [info] create check constraint queue_length on table public.oban_jobs

21:59:38.160 [info] execute "CREATE OR REPLACE FUNCTION \"public\".oban_wrap_id(value bigint) RETURNS int AS $$\nBEGIN\n  RETURN (CASE WHEN value > 2147483647 THEN mod(value, 2147483647) ELSE value END)::int;\nEND;\n$$ LANGUAGE plpgsql IMMUTABLE;\n"

21:59:38.161 [info] alter table public.oban_jobs

21:59:38.161 [info] execute "DROP FUNCTION IF EXISTS \"public\".oban_wrap_id(value bigint)"

21:59:38.162 [info] drop index if exists public.oban_jobs_scheduled_at_index

21:59:38.162 [info] drop index if exists public.oban_jobs_queue_index

21:59:38.162 [info] drop index if exists public.oban_jobs_state_index

21:59:38.163 [info] create index if not exists public.oban_jobs_queue_state_scheduled_at_id_index

21:59:38.163 [info] create index if not exists public.oban_jobs_attempted_at_id_index

21:59:38.164 [info] alter table public.oban_jobs

21:59:38.165 [info] alter table public.oban_jobs

21:59:38.165 [info] drop index if exists public.oban_jobs_queue_state_scheduled_at_id_index

21:59:38.166 [info] create index if not exists public.oban_jobs_state_queue_priority_scheduled_at_id_index

21:59:38.167 [info] execute "CREATE OR REPLACE FUNCTION \"public\".oban_jobs_notify() RETURNS trigger AS $$\nDECLARE\n  channel text;\n  notice json;\nBEGIN\n  IF NEW.state = 'available' THEN\n    channel = 'public.oban_insert';\n    notice = json_build_object('queue', NEW.queue);\n\n    PERFORM pg_notify(channel, notice::text);\n  END IF;\n\n  RETURN NULL;\nEND;\n$$ LANGUAGE plpgsql;\n"

21:59:38.167 [info] execute "DROP TRIGGER IF EXISTS oban_notify ON \"public\".oban_jobs"

21:59:38.168 [info] execute "CREATE TRIGGER oban_notify\nAFTER INSERT ON \"public\".oban_jobs\nFOR EACH ROW EXECUTE PROCEDURE \"public\".oban_jobs_notify();\n"

21:59:38.168 [info] alter table public.oban_jobs

21:59:38.173 [info] execute "ALTER TYPE \"public\".oban_job_state ADD VALUE IF NOT EXISTS 'cancelled'"

21:59:38.174 [info] enum label "cancelled" already exists, skipping

21:59:38.174 [info] create index if not exists public.oban_jobs_state_queue_priority_scheduled_at_id_index

21:59:38.174 [info] relation "oban_jobs_state_queue_priority_scheduled_at_id_index" already exists, skipping

21:59:38.174 [info] alter table public.oban_jobs

21:59:38.176 [info] create check constraint priority_range on table public.oban_jobs

21:59:38.177 [info] create check constraint positive_max_attempts on table public.oban_jobs

21:59:38.178 [info] create check constraint attempt_range on table public.oban_jobs

21:59:38.179 [info] drop index if exists public.oban_jobs_args_vector

21:59:38.179 [info] index "oban_jobs_args_vector" does not exist, skipping

21:59:38.179 [info] drop index if exists public.oban_jobs_worker_gist

21:59:38.179 [info] index "oban_jobs_worker_gist" does not exist, skipping

21:59:38.180 [info] drop index if exists public.oban_jobs_attempted_at_id_index

21:59:38.180 [info] create index if not exists public.oban_jobs_args_index

21:59:38.181 [info] create index if not exists public.oban_jobs_meta_index

21:59:38.182 [info] create table if not exists public.oban_peers

21:59:38.183 [info] execute "ALTER TABLE \"public\".oban_peers SET UNLOGGED"

21:59:38.185 [info] drop constraint priority_range from table public.oban_jobs

21:59:38.186 [info] create check constraint non_negative_priority on table public.oban_jobs

21:59:38.186 [info] execute "DROP TRIGGER IF EXISTS oban_notify ON \"public\".oban_jobs"

21:59:38.187 [info] execute "DROP FUNCTION IF EXISTS \"public\".oban_jobs_notify()"

21:59:38.187 [info] create index if not exists public.oban_jobs_state_cancelled_at_index

21:59:38.188 [info] create index if not exists public.oban_jobs_state_discarded_at_index

21:59:38.189 [info] execute "ALTER TYPE \"public\".oban_job_state ADD VALUE IF NOT EXISTS 'suspended' BEFORE 'scheduled'\n"

21:59:38.189 [info] enum label "suspended" already exists, skipping

21:59:38.189 [info] execute "COMMENT ON TABLE \"public\".oban_jobs IS '14'"

21:59:38.191 [info] == Migrated 20261212144922 in 0.0s
```
