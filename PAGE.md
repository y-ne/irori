this irori is improvement from my old irori that i wrote in my student days
when i still spam elixir.

that's what irori was inspired from, it was Elixir Oban.

but i just need an lightweight one with features that i really need
and a database structure that make sense only for me.

yep, irori works for me and if this silly idea on you. good for you.

---

even after simplified so many mechanism (i don't even know what am i doing at that time),
i still found so many thing that bothers me. for starter, this is what latest irori table look like.

```
id		BIGINT
payload		JSONB
status		VARCHAR(20)
retry_count	INT
max_retries	INT
next_retry_at	TIMESTAMPTZ
visible_at	TIMESTAMPTZ
errors		JSONB[]
created_at	TIMESTAMPTZ
completed_at	TIMESTAMPTZ
```

`next_retry_at` and `visible_at` overlap; one of them is enough.

`retry_count` / `max_retries` are confusing names (retries or runs?).
Oban uses `attempt` / `max_attempts`.

No `queue` column (a lane with its own concurrency limit) and no
`worker`/`kind` column (which handler runs the job), so every worker
used to have its own table (total mess).

No `priority`.

change errors to `JSONB`.
