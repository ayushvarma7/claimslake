# Steps only you can do

Nothing below has been run. Each related check is pending, not passed.

## 1. Databricks account and login
1. Sign up for Databricks Free Edition: https://www.databricks.com/learn/free-edition
2. Install the CLI: `brew tap databricks/tap && brew install databricks`
3. Log in: `databricks auth login --host https://<your-workspace>` (never commit the URL).

## 2. Capability probe (M0)
Import `scripts/probe/capability_probe.py` as a notebook, run it, and fill in `docs/capability-probe.md`.

## Note on downloads
`make download` needs no login. It fetches about 500 MB from data.cms.gov, cms.gov and api.fda.gov.
