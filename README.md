Irori is a pet project: a Postgres-driven queue system based on `Yy`'s Irori, which was written in Go and was itself inspired by Elixir Oban.

`\d irori`

```
Table "public.irori"
Column    |           Type           | Collation | Nullable |           Default
--------------+--------------------------+-----------+----------+------------------------------
id           | bigint                   |           | not null | generated always as identity
kind         | text                     |           | not null |
payload      | jsonb                    |           | not null | '{}'::jsonb
status       | text                     |           | not null |
priority     | integer                  |           | not null | 0
attempt      | integer                  |           | not null | 0
max_attempts | integer                  |           | not null | 5
errors       | jsonb                    |           | not null | '[]'::jsonb
run_at       | timestamp with time zone |           | not null | now()
created_at   | timestamp with time zone |           | not null | now()
completed_at | timestamp with time zone |           |          |
Indexes:
"irori_pkey" PRIMARY KEY, btree (id)
```
