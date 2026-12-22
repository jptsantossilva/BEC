# BEC Dependabot audit and remediation plan

**22 December 2026 · Approved and implemented · Final local validation completed**

[GitHub alerts](https://github.com/jptsantossilva/BEC/security/dependabot?q=is%3Aopen) returned **182 open alerts across 16 packages**, including nine critical alerts. Local HEAD and remote HEAD both resolved to [c8e0be8](https://github.com/jptsantossilva/BEC/tree/c8e0be88ae1813243acb4287e0f4d9fabb5dbc49). Local work in progress includes dashboard, persistence and test changes. Reproduce the baseline from the committed revision and repeat affected checks after integration. Exposure below follows source and declared dependencies. Live network reachability, installed production versions and proxy settings are unknown.

Start with outbound TLS trust and the dashboard HTTP server. In parallel, patch the docs development server and prepare the coupled Streamlit and Pillow upgrade. **180 alerts have a first patched version**. Track the other two individually. Success requires a reviewed resolution for every ID, a clean installation, passing regression checks and equivalent trading and persistence results. No dismissal is proposed.

## Inventory

The snapshot uses paginated `gh api --paginate 'repos/jptsantossilva/BEC/dependabot/alerts?state=open&per_page=100'`, one row per alert, advisory severity and case-normalized package names. All 182 GHSA identifiers are distinct. GitHub labels 181 relationships transitive and #332 unknown. The lock traces Pillow to three parents. All affected packages are transitive relative to the source manifests. Vite also has an explicit override.

| Ecosystem and file | Critical | High | Medium | Low | Total |
|---|---:|---:|---:|---:|---:|
| pip · requirements.txt | 8 | 89 | 63 | 10 | 170 |
| npm · package-lock.json | 1 | 4 | 6 | 1 | 12 |
| Total | 9 | 93 | 69 | 11 | 182 |

The target is the highest first-patched version reported for the package across this snapshot, excluding missing values. Recheck each affected range and any new advisories before locking. The appendix maps individual alerts to their own fix floors.

### pip · requirements.txt · Python 3.12

`requirements.in` pins 20 direct dependencies. The paths below start at direct dependencies and use the generated lock's via annotations. Both services install this graph. Tests share it, with no separate test-only alert identified.

| Package | Locked → target | C | H | M | L | Total | Origin |
|---|---|---:|---:|---:|---:|---:|---|
| certifi | 2026.1.4 → 2026.10.18 | 1 | 0 | 0 | 0 | 1 | requests, ccxt |
| tornado | 6.5.5 → 6.6.1 | 0 | 5 | 5 | 4 | 14 | streamlit, backtesting → bokeh |
| PyJWT | 2.12.0 → 2.15.0* | 1 | 4 | 10 | 1 | 16 | streamlit-authenticator |
| Pillow | 12.2.0 → 13.0.0* | 5 | 34 | 18 | 0 | 57 | streamlit, backtesting → bokeh, streamlit-authenticator → captcha |
| GitPython | 3.1.50 → remove or 3.2.1 | 1 | 24 | 8 | 0 | 33 | streamlit only |
| urllib3 | 2.7.0 → 2.8.0 | 0 | 2 | 1 | 0 | 3 | requests |
| idna | 3.11 → 3.15 | 0 | 0 | 1 | 0 | 1 | requests, ccxt → yarl, aiohttp → yarl |
| cryptography | 46.0.7 → 50.0.0 | 0 | 3 | 1 | 0 | 4 | ccxt, streamlit-authenticator |
| aiohttp | 3.13.4 → 3.14.4 | 0 | 12 | 14 | 5 | 31 | ccxt, python-binance |
| multidict | 6.7.1 → 6.9.1 | 0 | 0 | 1 | 0 | 1 | via aiohttp and yarl above |
| pyarrow | 23.0.0 → 23.0.1 | 0 | 1 | 0 | 0 | 1 | streamlit |
| soupsieve | 2.8.3 → 4.0.0 | 0 | 4 | 4 | 0 | 8 | beautifulsoup4 |

### npm · package-lock.json · development and CI

`package.json` declares only VitePress ^1.6.4 as a dev dependency, locked at 1.6.4 in lockfile v3. The deployed Pages output is static. Local dev, build-time rendering and processing repository content are the relevant boundaries.

| Package | Locked → target | C | H | M | L | Total | Path from VitePress |
|---|---|---:|---:|---:|---:|---:|---|
| vite | 6.4.2 → 6.4.6 | 1 | 1 | 5 | 1 | 8 | vite, forced by root override |
| @vue/server-renderer | 3.5.34 → 3.5.42 | 0 | 1 | 0 | 0 | 1 | vue → exact matching renderer |
| postcss | 8.5.14 → 8.5.23 | 0 | 1 | 1 | 0 | 2 | vite and vue → @vue/compiler-sfc |
| source-map-js | 1.2.1 → 1.2.2 | 0 | 1 | 0 | 0 | 1 | postcss and Vue compiler packages |

## Exposure and decision points

- **Production HTTPS.** Critical [#304](https://github.com/advisories/GHSA-6q48-6c7w-9gw2) concerns compromised intermediate keys under bundled roots. Requests and CCXT use certificate trust for external data and authenticated traffic. See `bec/exchanges/ccxt_adapter.py`, `kraken_adapter.py`, `okx_private_status.py`, `bec/balance_snapshots.py`, `bec/utils/telegram.py` and `bec/update.py`. urllib3 response streaming, decompression and proxy handling matter on these paths. IDNA risk depends on control of hostnames, limited by fixed endpoints. Keep TLS verification enabled.
- **Production HTTP and sessions.** Compose publishes 8080 on all interfaces. Tornado header, query and body processing (#311, #241, #313, #212) can precede application login. Client-specific Tornado findings need separate client use. In `bec/dashboard.py`, login, cookie restoration and logout use streamlit-authenticator 0.4.2. Its installed cookie model fixes HS256 and passes a symmetric cookie key. Critical [#229](https://github.com/advisories/GHSA-ffc3-869f-jxw9) depends on asymmetric key confusion, a weak match for this path. Browser-supplied cookies still justify prompt patching.
- **Image handling.** Critical #303 (FPX), #293 (multi-frame), #287 (TIFF output), #270 (Ghostscript) and #261 (JPEG) require specific decoding or writing paths. `bec/page_config.py` uses a local SVG and Material icon. The uploader in `pages/strategy_builder.py` accepts strategy JSON. No direct PIL processing of uploaded images was found. Review CAPTCHA generation, chart export and any new media inputs before release. Pillow 12.3.0 covers only 13 of 57 alerts.
- **Git operations.** Critical [#216](https://github.com/advisories/GHSA-284h-m62q-gf8w) requires a Git config write with crafted content. No direct GitPython clone or config write surfaced. The updater downloads a ZIP and Docker excludes .git. Risk rises for checkouts containing untrusted Git metadata. Prefer removing the dependency through Streamlit.
- **Exchange clients.** BEC uses synchronous CCXT and Binance Client. No aiohttp listener or direct async client surfaced. Client response parsing (#195), cookies, redirects and WebSockets merit coverage if activated through SDKs. Server-only aiohttp findings have lower exposure. Multidict #248 needs repeated view operations. Cryptography #159 concerns bundled OpenSSL, while verifier and PKCS#7 issues require specific APIs absent from the inspected BEC calls. Validate SDK and authentication imports across the major upgrade.
- **Data processing.** Streamlit serializes tables via Arrow. #140 concerns pre-buffered IPC file reads, with no matching upload flow identified. `bec/exchanges/binance_delisting_checker.py` parses external HTML using BeautifulSoup find/find_all and find_parent. The Soup Sieve selector compilation and expensive CSS matching paths have low observed exposure.
- **Docs.** Critical [#331](https://github.com/advisories/GHSA-p4f5-76q4-ffq7) requires a reachable Vite dev server. Keep development loopback-only and avoid tunnels until patched. Windows editor and path issues depend on developer environment. Vue SSR attribute injection, PostCSS map reads and source-map-js CPU exhaustion depend on crafted build inputs. Review generated HTML and build only trusted sources.

### Two exceptions requiring follow-up (*)

| Alert | Evidence and action | Closure criterion |
|---|---|---|
| [#332 Pillow](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9) | Medium, affected through 13.0.0. No ImageMath division/modulo path found. Keep untrusted expressions out of image processing. | Keep open. Recheck weekly and on Pillow releases until a verified fix can be locked and tested. |
| [#242 PyJWT](https://github.com/advisories/GHSA-gvp8-978c-rx2q) | Medium, 2.11.0 through 2.13.0. The cookie model supplies no shared options dictionary. 2.15.0 is outside the range, but GitHub lists no first patch. | Verify repeated decoding with independent claim checks, upstream status and the refreshed GitHub result. Keep tracked if unresolved. |

## Packaging and automation

- Dockerfile builds from python:3.12-slim, upgrades pip without a pin, installs requirements.txt and copies the tree. The base, installer and separate coleifer/sqlite-web:latest image have independent exposure outside this inventory. The Dockerfile runs no npm install. The .dockerignore file omits node_modules from its exclusions, so use a clean build context.
- docker-compose.yml references GHCR latest for dashboard and jobs_runner. Both share persistence. docker/entrypoint.sh links data.db, main.log and backtest output into /app/persist. Test the candidate by local image ID with disposable storage. Avoid pulling latest as a substitute for the candidate.
- .github/workflows/docker-publish.yml pushes to GHCR on main pushes and v* tags. .github/workflows/docs.yml runs Node 20, npm ci and npm run docs:build and deploys Pages on main pushes or manual dispatch. Neither provides a PR regression gate. Keep publishing disabled during validation. No Actions alerts appeared in this snapshot.
- Local updater installs requirements.txt into an existing environment. Removed lock entries may survive an in-place install. Compare fresh and upgraded disposable environments with pip inspect. Rebuild stale environments from the approved lock before considering removed packages resolved.

## Proposed small PRs

Numbers below are local to this plan. Start PRs 1–4 independently against the same baseline. Prepare PR 5 immediately and rebase after 2 and 3. Each row owns only the listed dependencies and required children. Stop for review if a resolver forces unrelated changes.

| PR | Scope and priority | Compatibility gate and focused validation |
|---|---|---|
| 1 | P0 · certifi | Requests 2.33.0 and CCXT 4.5.64 accept the floor. Check CA bundle change, trusted and rejected chains, timeout handling and mocked balance reads. |
| 2 | P0 · Tornado | Streamlit 1.54 accepts 6.6.1 and Bokeh 3.8.2 requires ≥6.2. Patch now because Bokeh retains it after PR 5. Exercise HTTP, WebSocket reconnect, upload limits and backtest chart rendering. |
| 3 | P0 · PyJWT | Authenticator requires ≥2.3.0. Check real cookie-model behavior with synthetic secrets, expiry and rejection tests including #242. |
| 4 | P0 · Vite override and lock | VitePress requests ^5.4.14. Existing override already forces major 6. Change only the override to 6.4.6 and regenerate its lock subtree. Check Node 20, plugin peers, build, preview and dev hot reload. |
| 5 | P0 · Streamlit 1.66.1 + Pillow 13, remove orphaned GitPython and gitdb/smmap | See server transition below. If delayed, split out GitPython 3.2.1 immediately (allowed by <4) and consider 12.3.0 as partial mitigation only. Account for #332 separately. |
| 6 | P1 · urllib3 and idna | Requests allows <3 and <4 respectively. Exercise HTTPS proxy configuration, chunked and compressed responses, bounded retries and Unicode hosts with local fixtures. |
| 7 | P1 · cryptography | Verify Python 3.12 Linux wheels and cffi 2.0.0, installed OpenSSL version and SDK compatibility. Run offline authentication and exchange tests. |
| 8 | P1 · aiohttp and multidict | 3.14.4 requires yarl ≥1.25.1 and <2. Current 1.22.0 must move. Validate CCXT and Binance imports, client lifecycle, cancellation, redirects and disconnects. |
| 9 | P1 · Vue family | Move vue and matching compiler/runtime packages together to 3.5.42. Check SSR, escaping and browser hydration. |
| 10 | P1 · PostCSS and source-map-js | Stay within locked parent ranges. Build CSS with local map fixtures and inspect assets and paths. |
| 11 | P2 · PyArrow | Verify wheel, nullable types, timestamps, numeric precision, table rendering and IPC round trips. |
| 12 | P2 · Soup Sieve | BeautifulSoup requires ≥1.6.1. Check 4.x compatibility using stored HTML fixtures, missing sections, dates and extracted symbols. |

[Streamlit 1.54.0](https://pypi.org/pypi/streamlit/1.54.0/json) requires Pillow <13. [1.66.1](https://pypi.org/pypi/streamlit/1.66.1/json) is the earliest stable release found after 1.54 supporting Pillow 13. It drops the GitPython and Tornado requirements and introduces Starlette, Uvicorn, AnyIO, python-multipart and itsdangerous. Audit new children before acceptance. Validate the internal script context import in bec/dashboard.py, use_container_width calls in strategy_builder and trading, authentication components, reverse proxy routing and session state. Isolate any necessary UI compatibility edits for explicit review. Preserve strategy calculations and risk rules.

## Implementation and regression gates after approval

1. Re-query alerts and record base SHA, interpreter, pip-tools, Node and npm versions. In a clean temporary checkout with synthetic configuration, capture baseline outputs first. Keep real credentials, production volumes and external API access out of tests. Stub all exchange transports, notifications, AI, updater and subprocess launches. Block external network during execution.
2. Use Python 3.12 and pip-compile against the existing lock, for example `pip-compile --output-file=requirements.txt --upgrade-package certifi==2026.10.18 requirements.in`. Repeat the flag only for approved packages. Change direct pins in requirements.in only when required. Review the diff, repeat compilation for stability, install into a fresh environment and run `python -m pip check`. Compare installed package trees and audit new dependencies. For npm use a targeted lock-only resolution, inspect `npm ls --all`, then `npm ci`, `npm audit` and `npm run docs:build`. Reject unexplained churn.
3. Set BEC_TEST_DB to a freshly initialized temporary SQLite path and BEC_TEST_KEEP_DATA=0. tests/conftest.py defaults to data.db and keeps rows. Isolate the working directory too for hardcoded relative paths. Provide synthetic schema and fixtures before cleanup hooks run. Run focused suites below with `.venv/bin/python -m pytest` and the indicated files under tests/unit unless specified. Add missing behavioral checks during implementation.
4. At Python PR completion run `.venv/bin/python -m pytest tests` and `.venv/bin/python -m py_compile bec/*.py bec/utils/*.py bec/exchanges/*.py bec/signals/*.py`. Build a clean local candidate image. Start isolated dashboard and runner with empty schedules, mocked adapters and temporary volumes, inspect logs and verify restart behavior. For docs PRs check local search, links, CSS and browser console after the build.
5. Compare the candidate graph with every affected range below using the GitHub alert details. Record remaining IDs, reason, owner and review date in each PR. After separately authorized integration, verify GitHub's default-branch rescan. Revert a failed candidate as a complete manifest/lock pair and retest the prior image in isolation. Keep persistent data intact. Push, merge and deployment require separate authorization.

| Area | Existing tests | Required assertions |
|---|---|---|
| Trading | test_trade_batch.py, test_live_risk_settings.py, test_balance_snapshots.py, integration/test_atr_stop_orders.py | Identical symbols, quantities, precision, fees, balances, stop loss and take profit. Fail closed on malformed replies. No duplicate intent on retry. |
| Kraken and OKX | test_ccxt_kraken_adapter.py, test_kraken_live_execution.py, test_okx_public_adapter.py, test_okx_private_status.py, test_okx_execution.py, test_exchange_runtime.py | Replay recorded synthetic OHLCV, precision and pair mapping, partial fills, timeout, immediate ID confirmation and restart reconciliation. Assert one mocked submit and exchange isolation. |
| Backtesting | test_backtest_risk.py, test_monte_carlo_risk.py, test_strategy_builder.py | Fix seed, candle data, timezone and commissions. Compare trade ledger, P&L, drawdown, fingerprints and approvals. |
| Streamlit | test_authentication_flow.py, integration/test_authentication_pages.py, test_trading_positions_grid.py | Run local dashboard on loopback. Check login, restore, logout, forged/expired cookie rejection, charts, grids, strategy JSON import and reconnect. |
| Jobs | test_jobs_runner.py | Validate lock contention, batching, exchange identity, pending exits, startup reconciliation and single dispatch using fake clock/processes. |
| Persistence | test_migrations.py, test_exchange_schema_migration.py, test_database_settings.py | Fresh and populated synthetic DB, repeat migrations and restart. Compare schema version, row counts, positions, orders and settings. Require integrity_check = ok and empty foreign_key_check. |

## Alert traceability

Each group lists the GitHub alert numbers sharing the same first patched version. Resolve an ID with `gh api repos/jptsantossilva/BEC/dependabot/alerts/NUMBER` for its GHSA and exact affected interval.

| Package | First patched | Alert numbers |
|---|---|---|
| @vue/server-renderer | 3.5.42 | 246 |
| aiohttp | 3.14.0 | 138, 139, 150 |
| aiohttp | 3.14.1 | 151, 152, 153, 154, 155, 156, 157, 158 |
| aiohttp | 3.14.2 | 193, 194 |
| aiohttp | 3.14.3 | 195 |
| aiohttp | 3.14.4 | 243, 244, 245, 250, 251, 252, 253, 254, 322, 323, 324, 325, 326, 327, 328, 329, 330 |
| certifi | 2026.10.18 | 304 |
| cryptography | 48.0.1 | 159 |
| cryptography | 49.0.0 | 223, 224 |
| cryptography | 50.0.0 | 196 |
| gitpython | 3.1.51 | 178, 179, 180 |
| gitpython | 3.1.52 | 222 |
| gitpython | 3.1.53 | 182 |
| gitpython | 3.1.54 | 183, 184, 185 |
| gitpython | 3.1.55 | 221 |
| gitpython | 3.1.56 | 192 |
| gitpython | 3.1.57 | 190, 191 |
| gitpython | 3.1.58 | 200, 201, 202, 203, 204, 205 |
| gitpython | 3.1.59 | 214, 215, 216, 217, 218 |
| gitpython | 3.1.60 | 236, 237 |
| gitpython | 3.1.62 | 238 |
| gitpython | 3.2.0 | 305, 306, 307, 308, 309, 310 |
| gitpython | 3.2.1 | 300 |
| idna | 3.15 | 137 |
| multidict | 6.9.1 | 248 |
| pillow | 12.3.0 | 165, 166, 167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177 |
| pillow | 13.0.0 | 261, 262, 263, 264, 265, 266, 267, 268, 269, 270, 271, 272, 273, 274, 275, 276, 277, 278, 279, 280, 281, 282, 283, 284, 285, 286, 287, 290, 291, 292, 293, 294, 295, 296, 297, 298, 299, 301, 302, 303, 314, 317, 318 |
| pillow | Unspecified | 332 |
| postcss | 8.5.18 | 189 |
| postcss | 8.5.23 | 197 |
| pyarrow | 23.0.1 | 140 |
| pyjwt | 2.13.0 | 144, 145, 147, 187, 188 |
| pyjwt | 2.14.0 | 225, 226, 227, 228, 229, 230, 231, 289 |
| pyjwt | 2.15.0 | 235, 249 |
| pyjwt | Unspecified | 242 |
| soupsieve | 2.8.4 | 163, 164 |
| soupsieve | 2.9.0 | 219, 220 |
| soupsieve | 2.10.0 | 315 |
| soupsieve | 3.0.2 | 319, 320 |
| soupsieve | 4.0.0 | 316 |
| source-map-js | 1.2.2 | 247 |
| tornado | 6.5.6 | 141, 160, 161 |
| tornado | 6.5.7 | 162 |
| tornado | 6.5.8 | 209, 210, 212 |
| tornado | 6.5.9 | 239, 240, 241 |
| tornado | 6.6 | 311, 312, 313 |
| tornado | 6.6.1 | 321 |
| urllib3 | 2.8.0 | 232, 233, 234 |
| vite | 6.4.3 | 148, 149 |
| vite | 6.4.4 | 255, 256, 257, 258, 259 |
| vite | 6.4.6 | 331 |

## Audit checks completed

- Retrieved all open alerts via GitHub CLI and compared remote HEAD with local HEAD. Verified all 182 IDs occur once in the traceability table and reconciled the 16 package rows by severity.
- Inspected manifests, lock origins, installed parent metadata, source call sites, test fixtures, Docker and both workflows. Checked candidate release metadata on PyPI and npm. These are compatibility candidates pending resolution and runtime tests.
- `npm run docs:build` passed with existing VitePress 1.6.4. This internal Markdown file sits outside the published docs tree.
- The initial audit excluded installation, regression suites and service startup. The final validation below covers those checks in isolation.

## Final validation of PRs 1–12

The final candidate was compared with the original commit `c8e0be8` in clean checkouts. Both Python environments passed `pip check` and core compilation. Both test runs reported 566 passes and the same pre-existing failure in `test_reconciliation_resolves_unknown_intent_by_client_id`.

- Both Node 20 builds produced the same ten HTML routes. SSR, browser hydration, search, navigation, CSS and hot reload passed. The npm audit went from eight vulnerability entries to zero.
- In the final Docker image, local TLS and proxy verification, retries, aiohttp and SDK lifecycle tests, synthetic authentication and cookies, Arrow IPC, charts, image handling, delisting fixtures, and dashboard and runner restarts passed. SQLite checks used disposable storage. The Docker smoke tests ran without external network access.
- Rechecked all 182 open alert records against every resolved instance in the final locks. Of these, 147 are at or above the published fix and outside the affected range. Another 33 refer to GitPython, which was absent from the clean final environment. This covers all nine critical alerts.

| Follow-up | Final evidence |
|---|---|
| [#332 Pillow](https://github.com/jptsantossilva/BEC/security/dependabot/332) | Pillow 13.0.0 remains in the affected range. GitHub lists no first patched version. |
| [#242 PyJWT](https://github.com/jptsantossilva/BEC/security/dependabot/242) | PyJWT 2.15.0 is outside the published affected range. Standard claim checks passed. GitHub lists no first patched version, so retain the follow-up until the default-branch scan confirms the outcome. |

An in-place pip install may retain the old GitPython package. Rebuild existing environments from the final lock and use a clean image for the eventual rollout. GitHub alert closure is pending the default-branch rescan.
