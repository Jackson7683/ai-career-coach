# ATS API sample responses

Captured on 2026-12-12 from the three public, unauthenticated job-board APIs,
so you can check what each API returns and what our `JobPosting` looks like.

| Board | Endpoint | Raw sample | Normalized |
| --- | --- | --- | --- |
| Greenhouse (Stripe) | `GET https://boards-api.greenhouse.io/v1/boards/stripe/jobs/8138044` | [raw](raw/greenhouse_stripe_job_8138044.json) | [normalized](normalized/greenhouse_stripe_job_8138044.json) |
| Greenhouse list | `GET https://boards-api.greenhouse.io/v1/boards/stripe/jobs` | [raw, first 3](raw/greenhouse_stripe_jobs_list.json) | |
| Lever (Palantir) | `GET https://api.lever.co/v0/postings/palantir?mode=json&limit=1` | [raw](raw/lever_palantir_postings_limit1.json) | [normalized](normalized/lever_palantir_posting.json) |
| Ashby (Linear) | `GET https://api.ashbyhq.com/posting-api/job-board/linear?includeCompensation=true` | [raw, first job](raw/ashby_linear_job_board.json) | [normalized](normalized/ashby_linear_job.json) |

## What to know

- **The raw files are trimmed.** The live board responses are 450 to 500 KB, so the
  committed files keep the first job(s) and shorten some long description fields.
  Every shortened field ends with `[... trimmed in the committed sample ...]`.
  The Greenhouse single-job file is complete.
- **Greenhouse double-escapes HTML** in `content` (`&lt;p&gt;...`), so the connector
  unescapes before stripping tags.
- **Lever** puts the description in `descriptionPlain`, the bullet sections in `lists[]`
  and the closing text in `additionalPlain`; the connector joins all three. Some
  companies have left Lever (for example `plaid` now returns `Document not found`).
- **Ashby** has no single-job endpoint; the connector fetches the board and filters.
  Unlisted jobs (`isListed: false`) are skipped.

## Check the APIs yourself

```bash
uv run python mcp_servers/job_fetcher/scripts/fetch_ats_samples.py            # live: full raw + normalized JSON into samples/live/ (git-ignored)
uv run python mcp_servers/job_fetcher/scripts/fetch_ats_samples.py --lever spotify --limit 3
uv run python mcp_servers/job_fetcher/scripts/fetch_ats_samples.py --offline  # rebuild samples/normalized/ from samples/raw/
```

Or just open the endpoint URLs above in a browser.
