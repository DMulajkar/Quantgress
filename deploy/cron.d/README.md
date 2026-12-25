# Deployment cron files

Four `/etc/cron.d` files, one per cadence group (not one per phase — fewer files to install, fewer places to make the `chmod 644` mistake). Install on the target box:

```bash
sudo cp deploy/cron.d/quantgress-* /etc/cron.d/
sudo chmod 644 /etc/cron.d/quantgress-*
mkdir -p /home/ubuntu/quantgress/logs
```

cron silently ignores any `/etc/cron.d` file with group/other write permission — no error anywhere, the job just never runs. `chmod 644` after every copy, not just the first.

| File | Phases | Cadence |
|---|---|---|
| `quantgress-daily` | 1-3 (`daily.py`), 11 (`scrape_short_volume.py`), 9 (`scrape_insiders.py`, plus `--live` at 05:30), 21 (`scrape_wsb.py`) | daily, staggered 15 min apart |
| `quantgress-weekly` | 7 (`scrape_contracts.py`), 12 (`scrape_patents.py`) | weekly, Sunday |
| `quantgress-quarterly` | 10 (`scrape_13f.py`), 6 (`scrape_lobbying.py`) | quarterly (Jan/Apr/Jul/Oct 1st) |
| `quantgress-annual` | 13 (`scrape_donors.py`), 16 (`scrape_execcomp.py`), 18 (`scrape_senate_annual.py`) | annual (Jan 2nd) |
| `quantgress-annual` | 19 (`scrape_house_annual.py`) | annual (Sep 2nd — after the August filing-extension deadline) |

**Phase 21 (`scrape_wsb.py`) is the one line here that genuinely can't be skipped.** Reddit's `/new` listing only pages back ~1000 posts, which on r/wallstreetbets is about two days — a longer gap is not recoverable from that endpoint at all, unlike every other phase here, which either re-walks a full index or gap-fills from a dated archive. It runs last (`:45`) because it is also the slowest: FinBERT scores every new post on CPU.

**Phase 9 (`scrape_insiders.py`) has two lines, and needs both.** Without arguments it loads the latest posted quarterly data set, which is up to a quarter behind; `--live` fills in the days since from EDGAR's daily index. If the live line has been off for more than 7 days, backfill once by hand with a wider window, e.g. `venv/bin/python scrape_insiders.py --live --days 90`. Check the per-day counts it prints: a weekday with 0 filings is either a market holiday or an index SEC refused to serve, and the second kind needs a rerun.

**Phase 17 (`scrape_trump.py`) has no cron file, deliberately.** ProPublica's DocumentCloud mirror for Trump's OGE 278-T filings has no fixed publication schedule — there's no real cadence to key a cron line off of. Run it manually (`py scrape_trump.py`) until a pattern in update frequency emerges.

**Phase 14 (`scrape_pageviews.py`) has no cron line, deliberately (confirmed live 2026-08-16).** It takes an explicit `--article` watchlist — there's no ticker→Wikipedia-title mapping yet, so an unattended call with no args just fails the same "usage: ..." error every time. It was in `quantgress-weekly` originally; pulled after a live full-scrape run hit exactly that failure. Run it by hand with `--article` until a watchlist exists.

Full reasoning and the "why not just run everything in `daily.py`" tradeoff: see the [Cron for Scheduled Python Scripts](../../../Second-Brain/05%20Patterns/Cron%20for%20Scheduled%20Python%20Scripts.md) wiki page.
