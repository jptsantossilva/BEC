
# Change Log
All notable changes to this project will be documented in this file.

## [2026-12-23]
- Market Analysis - Added interactive Bitcoin indicator charts with raw values, risk zones and daily incremental Bitview updates stored in SQLite.
- Macro On-Chain Risk - Added an equal-weight index with eight selectable indicators, a contributions table and automatic chart updates. SQLite saves each user's selection across sessions and restarts.

## [2026-12-22]
- Dependency Security - Updated the Python runtime and documentation dependencies covered by the Dependabot remediation plan. The updated locks address 180 reported alerts, including nine critical alerts.
- Dashboard - Upgraded Streamlit and Pillow and removed GitPython from the runtime lock. Rebuild existing Python environments from the lock to remove obsolete packages.
- Security Follow-up - Pillow alert #332 and PyJWT alert #242 remain under review. The documentation dependency audit reports zero vulnerabilities.

## [2026-11-17]
- Market Data - Updated BTC Supply in Profit/Loss to use Bitview's `day1` endpoint and date series, validate aligned indexes, and recover missing completed days after the API format change.

## [2026-09-20]
- Trading Safety - Prevented OKX and Kraken from exceeding the maximum position limit by atomically reserving slots for pending buy intents, including fixed-size stakes, while keeping excess positions open and allowing exits and reconciliation.
- Trading Dashboard - Separated open positions from pending buys and prevented duplicate or missing order history from distorting Unrealized PnL position counts.

## [2026-09-12]
- Market Data - Aligned market-phase analysis and live trading to a shared minimum of 200 closed candles, avoiding unnecessary insufficient-history alerts while preserving higher strategy-specific requirements.

## [2026-08-27]
- OKX Production - Retired OKX Demo Trading and its mandatory validation record, normalized OKX live controls to the Kraken-style gated workflow, and retained balance/order-history preflight, explicit sides, durable intents and reconciliation.
- Database Migration - Added additive migration 13 to reject active or unsettled Demo state, archive historical Demo records, disarm OKX production and live schedules during upgrade, and omit Demo entirely from new databases.
- Trading Settings - Removed Demo credentials, sandbox/manual-order tools, validation warnings, OKX-specific typed phrases, and the exclusive fee/backtest submission gates; archived Demo identities are hidden and cannot be selected.
- Backtesting Queue - Successful queued backtests now automatically create or refresh eligible top-performer candidates in `Positions`, making them available to the next live cycle without waiting for another market-phase run.
- Trading Safety - Candidate promotion requires the active exchange context, an enabled `1h`, `4h` or `1d` schedule, an approved and selected Main Strategy, current top-performer membership, positive return, matching commission/fingerprint metadata and passing approval rules.
- Position Persistence - Added atomic, idempotent candidate synchronization without a schema migration; existing rows receive only the latest rank and strategy-parameter snapshot while position, order, quantity, price and PnL state remain unchanged.
- Backtesting Operations - Job logs now report whether position synchronization inserted, updated or skipped a candidate and why; synchronization errors remain isolated from successfully completed backtests.
- Documentation and Tests - Documented the top-performer queue workflow and added regression coverage for eligibility gates, exchange/context mismatches, open-position preservation, duplicate prevention and partial synchronization failures.

## [2026-08-24]
- Live Trading Performance - Added an exchange-neutral batch engine to reduce execution time and react sooner to price changes by processing due `1h`, `4h` and `1d` cycles together while keeping all sell and buy decisions sequential.
- Market Data Efficiency - Consolidated duplicate symbol/timeframe requirements, reused candles in memory during each execution and fetched public OHLCV concurrently, reducing repeated exchange requests without introducing a persistent candle cache.
- Exchange Reliability - Added coordinated public rate limiting, cooldown handling and partial-failure isolation for Kraken, OKX and Binance.
- Scheduler - Enabled the validated batch path for Kraken, OKX and Binance, while retaining the legacy execution path as a simple allowlist rollback.

## [2026-08-23]
- Sell Execution - Added exchange-neutral residual dust handling for Binance, Kraken, OKX and OKX Demo: effective 100% exits can close positions below the market amount step without submitting a synthetic order or changing realized PnL, while preserving safeguards for locked balances, unsettled intents and tradable remainders.
- Trading Reliability - Standardized sell outcomes across automatic and manual workflows, prevented below-step precision errors and false take-profit execution, and added atomic position closure, operator notifications and regression coverage for partial fills and partial-sell policies.

## [2026-08-22]
- Dashboard Navigation - Keep the BEC logo visible across Streamlit multipage reruns instead of rendering it only during the initial dashboard module import.
- Responsive Sidebar - Keep the BEC trade-against identity and application version reachable at the bottom of the sidebar on desktop and short smartphone viewports, including mobile safe-area spacing.
- Trading Settings - Renamed the production exchange display name from `OKX (Production)` to `OKX`, matching Binance and Kraken while preserving its production environment metadata.
- Trading Diagnostics - Keep one stable public spot-market button while switching exchanges, retain interrupted checks across multipage reruns until success or failure, persist feedback, and show the number of supported and active markets loaded.
- OKX Market Data - Clamp OHLCV history to each instrument's `listTime`, paginate through the 300-candle OKX page cap even when a partial page is returned, and deduplicate and order candles by timestamp without fabricating history before market listing.
- OKX Reliability - Coordinate public requests from dashboard and runner processes with a shared 0.15-second throttle and retry only transient rate-limit, timeout, network and availability failures while preserving permanent error causes.
- Exchange Market Data - Added exchange-neutral helpers for retrieving the latest required number of closed OHLCV candles and close-price frames, excluding the current incomplete candle.
- Backtesting - Preserve the configured 1d, 4h and 1h history windows plus warm-up candles for both manual and market-phase initiated runs; Full history now paginates from the existing 2010 reference through the present, adjusted to the market listing date.
- Market Phases - Request exactly 201 closed candles for DSMA200 calculations and quietly skip recently listed markets with fewer than 200 usable candles.
- Strategy Builder - Calculate live candle requirements per timeframe from resolved indicator periods, composite warm-ups, transforms, window conditions, crossovers, higher-timeframe alignment and ATR risk settings, including custom periods above 200.
- Live Trading - Precompute the maximum history required by all BUY and SELL evaluations, reuse each exchange/symbol/timeframe response through a cycle-local cache, and skip all signal evaluation and order submission for markets with empty, unavailable or insufficient history.
- Telegram - Aggregate live OHLCV failures into one exchange-neutral warning per trading cycle, grouped by cause, and distinguish empty or insufficient history from exhausted transient retries without exposing token-bearing URLs.
- Tests - Added regression coverage for OKX listing-time clamping, 300-candle pagination, retries and throttling, dynamic strategy warm-ups, full-history backtesting, market-phase lookbacks, cycle caching, grouped notifications and fail-closed BUY/SELL execution.

## [2026-08-21]
- Balances - Added exchange-neutral daily balance snapshots for the active Binance, Kraken, OKX Production, or OKX Demo identity, with transient read retries and USD/BTC valuation through direct, inverse, or BTC-bridged spot markets.
- Balances - Isolated snapshot persistence by an explicitly captured `Exchange_Id`, preventing a concurrent active-exchange change from attributing balances to the wrong exchange while preserving atomic daily replacement.
- Market Phases - Run the read-only balance snapshot for every capable active exchange while allowing public daily analysis to continue when credentials or the private balance API are unavailable.
- Balances Dashboard - Show the active exchange, latest successful snapshot date, and a warning when balance history is stale.
- Kraken Order Confirmation - Persist successful `AddOrder` acknowledgements as pending and query the returned txid after 1, 2 and 4 seconds without ever retrying submission; unresolved intents fall back to the compatibility-named one-minute reconciler.
- Kraken Reconciliation - Skip private API construction when no intents exist, resolve by txid before client-id history scans, preserve duplicate protection as a non-fatal structured skip, and retain idempotent partial-fill processing.
- Scheduler - Rename the compatibility-named `orders_reconcile_15m` job to the cadence-neutral `orders_reconcile`, automatically preserving its enabled state and `last_run` while removing obsolete schedule aliases.
- Kraken Operations - Expand the read-only preflight and dashboard guidance to require balance plus open/closed order-history access while continuing to prohibit withdrawals.
- Telegram - Separate submitted, executed or Kraken-closed, and confirmed timestamps; include confirmation delay and source, and remove the ambiguous `Reconciliation: persisted` field.

## [2026-08-20]
- Trading Settings - Show only OKX Production alongside Binance and Kraken in normal exchange management, automatically validate its credential-free public markets when saving, move the isolated OKX Demo identity into an advanced production-validation workflow, and allow strictly read-only OKX balance checks without changing the current run mode.
- Trading Settings - Fixed duplicate Streamlit keys when the OKX read-only check appears in both exchange management and diagnostics.
- Trading Diagnostics - Added an optional collapsed list of active BEC spot trading pairs beneath the public market summary.

## [2026-08-10]
- Documentation - Reworked the README around BEC's multi-exchange spot architecture, clarified the one-active-exchange limitation, documented Binance, Kraken, OKX production and OKX Demo capabilities, and aligned Docker environment setup and safety guidance with the current application.
- Kraken Live Execution - Classify explicit regional asset restrictions as definitive order rejections, settle affected intents without reconciliation, automatically add the restricted base asset to the BEC blacklist, and block subsequent automatic buys for blacklisted assets.
- Telegram - Include symbol, timeframe and strategy in live submission failure alerts, with a dedicated regional-restriction message explaining the rejected intent and automatic blacklist action.
- Market Phases - Apply base-asset blacklist entries to both Binance-style symbols such as `XMRUSDC` and canonical CCXT symbols such as `XMR/USDC`.

## [2026-07-28]
- Trading Settings - Added an on-demand, public read-only SPOT market diagnostic for the active exchange. It summarizes direct USDC, USDT and BTC markets, active markets available to BEC, and native unavailable states such as `cancel_only` and `post_only`, without using credentials or submitting orders.
- Market Phases - Renamed the exchange-neutral market service alias from `binance` to `exchange_service` in the market-phase workflow, clarifying that it uses the active exchange adapter.
- Trading Settings - Fixed stale Active exchange selector state so it refreshes from the persisted active exchange without discarding a newly selected exchange awaiting explicit application.

## [2026-07-27]
- Kraken Live Execution - Generate Kraken-compatible 32-character client order IDs, validate unsupported IDs before intent persistence, classify Kraken `cl_ord_id` validation errors as definitive rejections, and settle previously misclassified intents during reconciliation without resubmitting an order.
- Trading Settings - Reorganized exchange controls into a production-first summary with collapsed management and diagnostics sections, contextual OKX confirmation, on-demand reconciliation, and hidden-by-default Kraken/OKX validation tools.
- Telegram - Copy confirmed position-opening alerts to the position alerts bot, including the first filled buy discovered during order reconciliation.

## [2026-07-23]
- Trading Settings - Synchronized the 1d, 4h and 1h execution toggles with persisted job schedules on every render, preventing stale Streamlit session state from showing incorrect values after page navigation.
- Kraken Public Data - Added a shared cross-process throttle for dashboard, manual commands and scheduled jobs, serializing public requests with a 1.1-second minimum interval and coordinating cooldowns before `load_markets` and every OHLCV page.
- Kraken Reliability - Added transient-only retries for rate limits, DDoS protection, request timeouts and temporary exchange unavailability, using seven retries with exponential backoff, a 60-second cap and jitter while leaving private requests and orders untouched.
- Backtesting Safety - Exhausted transient Kraken failures now stop manual and top-performer processing without changing prior trading approvals, recording `Backtest_Failed` or marking pending symbols as completed; Telegram alerts are sent only after all retries are exhausted.
- Runtime Logging - Centralized the root and package CLI entrypoints and replaced silent fatal-Telegram notification catches with token-safe secondary-failure logging while preserving exit codes.
- Docker Security - Removed the hardcoded SQLite web admin password, made `SQLITE_WEB_PASSWORD` mandatory at Compose validation time, and restricted port 8081 to the Docker host loopback interface.
- Telegram - Consolidated duplicated HTTP request/error handling across messages, trade alerts, photos and files into one shared helper while preserving each payload type and the configured timeout.
- Telegram - Isolated multi-destination delivery failures, prevented token-bearing request URLs from appearing in error logs, fixed multipart delivery to the Errors bot and ensured uploaded media files are always closed.

## [2026-07-22]
- Trading Settings - Shared strategy, position sizing, locked-value, overview and Telegram settings are now shown for every active exchange, including Kraken, while unavailable private balances no longer hide the configuration controls.
- Telegram - Trading cycle reports now show execution duration with two decimal places, making sub-second executions visible instead of reporting them as `0s`.
- Telegram - Replaced the technical active-exchange prefix, such as `[exchange_id=2:kraken]`, with the readable exchange name, such as `Kraken`, while retaining the detailed identity in operational logs.
- Kraken Markets - Prevented legacy REP/REPV1 display aliases in Kraken's full public market catalog from blocking USDC market-phase scans; canonical market symbols now take precedence while both markets remain addressable by unambiguous identifiers.

## [2026-07-05]
- Kraken Live Execution - Added explicitly gated private balances and spot market orders through CCXT, with buy/sell flags disabled by default and no withdrawal support.
- Order Safety - Added durable pre-submission intents, unique client order IDs, uncertain-outcome protection, startup/scheduled reconciliation, partial-fill accounting, fee/net quantity persistence and idempotent position updates.
- Order Validation - Enforced Kraken market precision, amount/cost limits, a configurable 1% base-quantity buffer and `accumulate`, `sell_all` or `skip` below-minimum partial-sell policies.
- Database - Added additive migration version 6 for live-operation flags and order-intent/reconciliation metadata.
- Backtesting - Added exchange-specific commissions, immutable queue context, exchange-aware fingerprints and context-matched trading approval for Binance and Kraken.
- Kraken Backtesting - Enabled public-data backtests and Monte Carlo analysis with normalized Kraken symbols while keeping all private Kraken operations disabled.
- Backtesting Reports - Included exchange identity in results, queues and generated report filenames to prevent Binance/Kraken collisions.
- Database - Added additive versions 4 and 5 for exchange-specific backtesting, preserving the existing Binance commission and active exchange on upgrades while configuring Kraken at 0.4%/USDC.
- Trading Settings - Added an exchange configuration table for enabled state, validated quote asset, spot taker fee and operator-triggered public API health checks.
- Trading Dashboard - Prevented stale Streamlit row selections from crashing after deleting the final open position.

## [2026-07-03]
- Exchanges - Added the canonical `ExchangeAdapter` contract, normalized market, balance, ticker, order book, order, fill, validation, and health types, and a native `BinanceAdapter` implementation.
- Exchanges - Routed trading, signals, market-phase ranking, backtesting, market indicators, balances, and dashboard trading actions through an exchange-neutral compatibility service while preserving existing Binance behavior.
- Exchanges - Restricted direct `python-binance` imports to the native Binance adapter and added architecture and adapter contract tests to enforce the boundary.
- Trading Settings - Fixed dashboard startup for databases without the obsolete global `take_profit_enabled` setting; take-profit activation continues to be resolved from each strategy's risk configuration.
- Database - Added an ordered, checksummed SQLite migration framework with transactional execution, integrity and foreign-key validation, row-count reports, and idempotent migration tracking.
- Database - Added migration dry-run on a temporary SQLite copy, mandatory backups for manual apply, backup checksums/restoration, and startup blocking for pending table rebuilds.
- Database - Prevented position cleanup from leaving orphaned `Locked_Values`; released locks are removed transactionally and positions with active locks cannot be deleted.
- Database - Added the manual exchange-aware schema migration, Binance legacy backfill, normalized symbol metadata, exchange-aware uniqueness, order execution fields, unresolved-symbol reporting, and safe no-default behavior for new installations.
- Database - Stopped normal application startup from repeating the exchange-aware backfill and table-rebuild migration, removing unnecessary SQLite write contention without changing the schema, timeout, or journal mode.
- Telegram - Prevented operational warnings sent directly to the errors bot from being delivered twice.
- Multi-Exchange Runtime - Scoped orders, positions, rankings, PnL, balances, backtests, locks, signals, and job queues to the app-wide active exchange.
- Trading Dashboard - Added active exchange selection, no-exchange warnings, job activation, and switching protection for open positions and unsettled orders; logs and Telegram messages now include exchange identity.
- Exchanges - Added the pinned CCXT backend and a Kraken public-data adapter for spot markets, aliases, precision, limits, OHLCV, ticker, order book, health checks, and cached metadata.
- Kraken Safety - Added Kraken as an explicitly public-data-only selection; private balances and orders remain disabled and selecting Kraken does not enable scheduled trading jobs.

## [2026-06-12]
- Market Analysis - Added a generic Market Indicators dashboard for bull and bear market signals, with separate Top Signals and Bottom Signals tables.
- Market Analysis - Added the BTC Supply Profit/Loss indicator page with BTC price, Supply in Profit, Supply in Loss, event markers, compact descriptions, and configurable signal thresholds.
- Market Analysis - Added an optional enabled-by-default `btc_supply_profit_loss_1d` scheduled job to update cached market indicator data and send informational Telegram alerts.
- Market Analysis - Added Bitview/Bitcoin Research Kit as the external source for BTC Supply Profit/Loss data, preserving cached history when the external source is unavailable or rate limited.


## [2026-05-25]
- Trading - Live buy evaluation now ignores pending candidate positions whose `Strategy_Id` is not in `settings.main_strategies`.
- Market Phases - Daily refresh now removes pending `Positions` candidates (`Position = 0`) for strategies that are no longer selected as Main Strategies, while preserving open positions.

## [2026-05-22]
- Telegram - Fixed closed-position messages to avoid duplicate timeframe and preserve strategy setup parameters.
- Market Phases - Daily candidate backtesting now runs only selected Main Strategies and active/open-position timeframes.
- Market Phases - Added candidate backtest cache using fingerprint and refresh interval.
- Market Phases - Top-rank candidates are now inserted after backtesting refresh/cache validation.
- Backtesting Settings - Added configurable `Candidate_Backtest_Refresh_Days`.
- Backtesting - Manual and queued backtests now write candidate-refresh checkpoint metadata.
- Backtesting - Failed candidate backtests no longer mark stale results as fresh.
- Trading - New entries now require saved strategy parameters and an approved backtest.
- Trading Dashboard - Realized PnL now includes a rolling period grid for `24h`, `7d`, `14d`, `30d`, `90d`, `6m`, and `1y` weighted PnL%.
- Trading Auto-Switch - BTC strategy backtest now reuses the candidate refresh cache.

## [2026-05-21]
- Strategy Builder - My Strategies is now the default tab, editable strategies can be cloned directly, and strategy status values are color-coded in the grid.
- Strategy Builder - Added user-editable availability flags for Main Strategies and Bitcoin Strategy, matching the built-in template usage flags.
- Strategy Builder - Moved Definition_JSON and metadata details into collapsed advanced expanders, with a Definition_JSON download button.
- Strategy Builder - Added `1w` timeframe support in strategy conditions, backtesting controls and declarative strategy validation.
- Strategy Builder - Reduced built-in strategy optimization parameter grids to avoid excessive overfitting combinations and long backtest runtimes.
- Trading Dashboard - Bitcoin Strategy labels now show latest BTC backtesting Quality and Grade when available, or `NA` when no result exists.
- Trading Dashboard - Realized PnL now supports multi-strategy analysis with per-period strategy filters, strategy ranking, strategy/timeframe matrix, overview KPIs, exit reason analytics, live vs backtest comparison, and CSV export for closed trades.
- Trading Dashboard - Realized PnL now includes an `All time` period option while defaulting to the current year and month when available.
- Trading Dashboard - Realized PnL year/month filters now use closed `SELL` trades only, and strategy options are limited to strategies that actually have closed trades in the selected period.
- Trading Dashboard - Added monthly realized returns heatmap and monthly returns distribution for closed trades, with strategy filtering and explicit `(Missing strategy)` handling for historical trades without strategy metadata.
- Backtesting Results - Added `1w` as an available timeframe option.
- Trading Auto-Switch - Bitcoin auto-switch now evaluates approved Strategy Builder strategies instead of legacy hardcoded strategy branches.
- Trading Auto-Switch - Added idempotent signal processing by strategy, BTC pair, signal direction, effective signal timeframe and candle id so weekly BTC strategies can be checked daily without repeating the same weekly conversion.
- Trading Auto-Switch - Added `Auto_Switch_Signals` persistence and `1w` data loading support for declarative Bitcoin strategies with fixed weekly operands.
- Strategy Builder - Added builtin Bitcoin strategy templates for `bullmarketsupportband` and `wema20` so production updates can seed them automatically.
- Strategy Builder - Fixed saving drafts after metadata JSON was moved out of the editor advanced panel.
- Market Phases - Removed the TradingView top performers file export and kept Telegram reports focused on the actual ranked top performers.

## [2026-05-20]
- Backtesting - Improved reliability for migrated built-in and custom strategy backtests, including queued jobs, optimized runs and scheduled market-phase backtests.
- Backtesting - Fixed declarative strategy result handling so reports, trades, strategy status and results grids remain aligned with the selected strategy.
- Backtesting - Added a configurable maximum for optimization parameter combinations to keep optimized backtests from running for excessive durations.
- Backtesting - Declarative strategy optimization now uses the native `bt.optimize()` path with parameters from `Definition_JSON`; `Optimization_Max_Combinations` is now an overfitting alert instead of a hard execution limit.
- Backtesting - Improved declarative strategy performance by reusing precomputed indicators during candle iteration and caching external timeframe data for optimized runs.
- Backtesting Results - Running backtests from filters now supports multiple selected strategies, timeframes and symbols, even when no result rows exist yet.
- Backtesting Results - Added warnings and confirmation before running optimized backtests that exceed the configured parameter-combination overfitting alert threshold.
- Backtesting Queue - Existing matching positions now receive updated strategy parameters after successful queued backtests.
- Backtesting Queue - Queue display now prioritizes running jobs first, then queued jobs, then historical jobs.
- Jobs Runner - Added a single-runner lock to avoid multiple queue runners processing the same local database concurrently.
- Monte Carlo Analysis - Candles-based simulations now support declarative strategies from My Strategies, apply saved optimized parameters from backtest results and reuse declarative multi-timeframe data cache.
- Top Performers - Strategy resolution is now consistent across migrated built-in and custom strategies.

## [2026-05-19]
- Strategy Builder - Added a no-code page to create, edit, clone, import and export custom trading strategies.
- Strategy Builder - Added AI-assisted strategy creation from plain language prompts.
- Backtesting - Custom strategies can now be backtested, optimized and shown in results like built-in strategies.
- Backtesting - Strategy reports now include the indicators used by custom strategies, including higher-timeframe indicators.
- Backtesting - Fixed higher-timeframe indicators in the price chart so daily indicators display at the correct price scale on 4h/1h backtests.
- Trading - Live trading can now use approved custom strategies with their saved rules and risk settings.
- Trading Dashboard - Open positions now show take-profit progress and ATR trailing stop details more clearly.
- Telegram - Added compact daily and routine trading summaries to reduce noisy trade-cycle messages.
- Database - Added automatic support for custom strategy definitions, strategy packages and flexible take-profit tracking.

## [2026-05-12]
- Dashboard Authentication - Fixed login, logout, cookie handling, logout confirmation and default dashboard redirect after login.
- Dashboard Layout - Fixed Streamlit wide mode setup for the main dashboard entrypoint.
- Tests - Added authentication and login page tests.
- Monte Carlo Analysis - Updated the MC Score calculation to give more weight to median results.
- Monte Carlo Analysis - Fixed Monte Carlo report generation for trade-order shuffling.
- Monte Carlo Queue - Changed job ordering to show the most recent jobs first.
- Balances - Fixed duplicated daily balance snapshots and added cleanup for existing duplicated rows.
- Trading Dashboard - Unrealized PnL position durations now refresh in memory whenever the tab renders.
- Trading Dashboard - Selected open positions can now show their related sell orders directly below the positions grid.

## [2026-05-11]
- Monte Carlo Analysis - Added queued Monte Carlo robustness tests with trade-order shuffling and candles-based market path simulations.
- Monte Carlo Analysis - Added result reports, MC Score, interpretation labels, styled results grid, progress visibility and contextual help.
- Monte Carlo Analysis - Added cleanup tools for selected, method-specific and older Monte Carlo analyses, including automatic 30-day retention cleanup.
- Documentation - Added the user manual.

## [2026-05-07]
- Trading Dashboard - Settings / Take-Profit Levels now include an `Enable Take-Profit Levels` checkbox, allowing TPs to be temporarily disabled without clearing the configured TP percentages or amounts.
- Trading / Backtesting - Take-profit execution now respects the global take-profit enable setting, and backtest reports/AI analysis include that enabled/disabled state.
- Backtesting Results - Fixed report file lookup and generation paths to use the project root instead of the process working directory, preventing missing HTML reports when production services start from a different folder.
- Docker - Backtesting reports now use the shared `/app/persist/backtest_results` volume when available, with `/app/static/backtest_results` symlinked to it so the dashboard and jobs runner see the same generated files.
- Backtesting Results - Missing report warnings now show the expected absolute path, filename variants checked, and existing report files for the selected symbol to make production path issues easier to diagnose.
- Trading Dashboard - Top performers eligibility grids now show `Trading_Approved` and `Trading_Rejection_Reasons` immediately after `Symbol` for easier approval review.
- Trading Dashboard - Position row actions were moved directly below each positions grid; selecting a position now shows contextual `Delete Position` and `Manual Sell` buttons before the top performers eligibility expander.
- Trading Dashboard - Replaced the separate `Forced Sale` block with a contextual `Manual Sell` dialog that supports partial or full manual sells for the selected position, including default sell reason, confirmation, and clearer button icons.

## [2026-05-06]
- Trading - Added support for multiple main trading strategies. Settings now allow selecting multiple main strategies and trading/backtesting refresh flows keep strategy-specific candidates separated.
- Trading - Positions and orders now track strategy metadata (`Strategy_Id`, `Strategy_Name`, `Strategy_Params_JSON`) so buys, sells, forced sells, deleted positions and PnL updates target the correct strategy-specific position.
- Trading Dashboard - Unrealized PnL now shows strategy and signal setup details per open position, and manual sell/delete actions use the selected position id instead of only symbol/timeframe.
- Trading Dashboard - Reworked dashboard tab navigation to use a stateful segmented control intended to preserve the selected section when navigating away and back.
- Trading Logic - Live buy/sell evaluation now reads strategy-specific parameters from the position/backtest result and supports strategy-specific conditions, including `hma_rsi_linreg`.
- Backtesting Results - Added a backtesting queue workflow, including queuing selected result rows, queue status, batch progress, recent job list and latest job log display.
- Jobs Runner - Added background execution for queued backtesting jobs, with per-job log files, status updates, failure handling and reset of interrupted running jobs on restart.
- Backtesting Results - Improved report file lookup to handle strategy id filename variants and static log/report links.
- Backtesting Settings - Added quality score/grade approval rule guidance and validation, including `Quality_Grade_Min`.
- Database - Added automatic schema support for strategy metadata on `Positions` and `Orders`, plus the new `Backtesting_Jobs` queue table and helper APIs.

## [2026-05-05]
- Backtesting - Added Strategy Quality Score to backtest results, including score, grade, components, penalties and summary details.
- Backtesting Settings - Added Buy & Hold benchmark start mode, allowing users to choose between indicator warm-up and first data candle.
- Backtesting - Added risk management, ATR trailing stop, take-profit configuration and exit reason tracking to backtest trades.
- Backtesting - Added higher-timeframe market phase and daily LINREG filters for supported strategies.
- Backtesting Results - Added AI analysis support for selected backtests using stats, config, trades and quality score context.
- Database - Added automatic schema updates for new backtesting settings, quality score, config JSON and trade risk/exit fields.

## [2026-04-14]
- Database - Added automatic schema reconciliation for `Backtesting_Results` on startup in `utils/database.py`. Missing columns from `db_scripts_2026-02-12.sql` are now created automatically (`Trades`, `Win_Rate_Perc`, `Best_Trade_Perc`, `Worst_Trade_Perc`, `Avg_Trade_Perc`, `Max_Trade_Duration`, `Avg_Trade_Duration`, `Profit_Factor`, `Expectancy_Perc`, `SQN`, `Kelly_Criterion`, `Max_Drawdown_Perc`), preventing runtime errors when SQL migration scripts were not applied manually.
- Docker - Updated `sqlite_web` service in `docker-compose.yml` to require authentication via `SQLITE_WEB_PASSWORD` and `--password`.
- Dashboard - Update banner (Docker mode) now shows a cleaner single-card layout with the update command and an optional Dockge shortcut (`Open Dockge`).
- Trading Dashboard - Settings / Overview metrics now preserve BTC precision (up to 8 decimals) for `Balance`, `Locked`, and `Next Position Size`, avoiding 2-decimal rounding in BTC mode.

## [2026-04-13]
- Dashboard - Settings / Take-Profit Levels - Fixed `RPS` (Remaining Position Size) initial rendering to use stored TP Amount values on first load; previously values could appear as `100.00` until a TP field was edited.

## [2026-04-10]
- Dashboard / Jobs Runner - Timeframe toggles (`main_1d`, `main_4h`, `main_1h`) now keep running sell checks for existing open positions even when disabled; disabled timeframes still do not open new positions.

## [2026-02-22]
- Trading - Improved the "Sell condition not fulfilled" message to include `FastEMA`, `SlowEMA` (8 decimals), and the evaluated `SlowEMA > FastEMA` result for easier troubleshooting.

## [2026-02-20]
- Backtesting - Backtesting EMA updates now propagate to `Positions` for existing symbol/timeframe rows, including open positions (`Position = 1`). Even when a symbol/timeframe is rejected by approval rules, existing `Positions` rows still receive latest `Ema_Fast`/`Ema_Slow` values from backtesting.
- Database - SQLite connection handling was changed from a shared global connection to a per-thread connection in `utils/database.py`, reducing `sqlite3.InterfaceError` issues in concurrent contexts.

## [2026-02-19]

### Added
- Backtesting Results - Added `Trading_Approved` and `Trading_Rejection_Reasons` fields per symbol/timeframe/strategy so approval status is persisted at backtest level.
- Trading Dashboard - Top Performers approval view in Unrealized PnL tab, split by timeframe (`1d`, `4h`, `1h`) inside optional expanders.

### Changed
- Config - Continued migration away from legacy globals to a single settings service interface (`load_settings`, `read_setting`, `update_setting`, `update_settings`).
- Top Performers flow - Positions insertion now respects backtesting approval outcome before adding symbols to `Positions`.
- Backtesting Settings page - Refactored `pages/backtesting_settings.py` to a cleaner entry-point structure.

## [2026-02-12]

### Added
- Docker - Local deployment via docker-compose (dashboard, jobs runner, sqlite-web).
- Admin - Default admin password set to "not-financial-advice" on fresh installs.
- Jobs runner - Corrected schedule path for `super_rsi` signal script.
- Dashboard - Forgot Password - Users can now reset their password directly from the login screen. A new random password will be generated and sent securely. When resetting a password, users now receive the new password via Telegram as a single message, making it easy to copy and paste during login.
- Dashboard - Settings - Take-Profit Levels now include the Remaining Position Size (%) to show the remaining position size compared to the initial position. 
- Backtesting - Settings - Added per‑strategy optimization controls and approval rules; backtest results are now filtered by rule thresholds to accept or reject symbols for trading.

### Changed
- Docker - Ports aligned for dashboard (80) and sqlite-web (8080).
- README - Updated installation instructions to prefer Docker/GHCR and curl-based setup.

### Fixed
- Dashboard - Realized and Unrealized PnL - PnL_Perc now uses position-size weighting (Sell_Position_Value / Position_Value) so percentages reflect true portfolio impact.

## [2025-03-27]

### Fixed 
- Trading - Fixed an issue where some crypto assets were not showing up correctly in the balance snapshot. This also affected the calculation of top-performing assets, which could prevent the list of symbols to trade from updating as expected. Backtesting results were also impacted by this issue.

## [2025-03-25]

### Added
- General - Added an automated script to detect new Binance delisting announcements and sends alerts via Telegram if new delistings are detected.
- General - Moved settings from the config.yaml file to the Settings table in the database. This change prevents rare cases where the YAML file could lose its configurations.
- Dashboard - Auto Switch - Previously, when using auto-switch and trading against BTC, the system would automatically convert BTC to USDC upon triggering the auto-switch sell event. A new option - Stablecoin for Auto-Switching - now allows users to select their preferred stablecoin (USDT or USDC) for conversion.
### Changed
- Dashboard - Run Backtesting - Removed the Run Backtesting button as it no longer serves a functional purpose. It was only used for testing.
- Dashboard - The maximum number of open positions is no longer limited to 50.
- Dashboard - Next Trade Position Size – Improved the display format to enhance readability.
- Update - The update process no longer saves backtesting files in the backup folder, as they can take up several gigabytes of storage. Increased the compression ratio of backup files to reduce their size further.
### Fixed 
- Dashboard - Blacklist - Resolved issues where blacklist items were not being correctly stored or deleted.
- Dashboard - Backtesting Results - Fixed an issue where the start and end date filters were not applied correctly. Previously, if a backtest did not fully fall within the selected date range, no results were shown. Now, results are displayed when the backtest period overlaps with the selected date range.
- Dashboard - Backtesting Results - Corrected the trade counter for positions with a return < -20% to ensure accurate tracking. 

## [2024-12-26]

### Added
- Trading - added the option to use trade against USDC
### Changed
- 
### Fixed 
- 

## [2024-09-25]

### Added
- 
### Changed
- 
### Fixed 
- Trading - Auto Switch - The auto switch is getting the latest candle data of BTC to make decisions. Previously, was mistakenly including the current real-time price along with daily close data. This has been corrected to only use the previous daily close prices.

## [2024-09-22]

### IMPORTANT NOTE:
- Its is mandatory to restart the server after update due to an upgrade on the web framework. 
 
### Added
- 
### Changed
- 
### Fixed 
- Trading - An error occurred when a symbol, with an open position, was delisted from the exchange, preventing access to its price history. To resolve this issue and allow for future trading opportunities, an option to delete the position has been introduced.

## [2024-04-09]
 
### Added
- 
### Changed
- 
### Fixed 
- Trading - In certain instances, disparities were observed in the EMA values. To address this issue, it was necessary to augment the quantity of historical price data required for accurate EMA calculations.

## [2024-04-08]
 
### Added
- Trading - Telegram - When 'Trade Against Auto Switch' is enabled and a trigger occurs, users will receive a Telegram alert message notifying them that the auto switch has occurred.
### Changed
- Backtesting - Previously, in the backtesting process, the Best EMAs results were being updated without distinction for both open positions and symbols waiting for position to be opened. However, this update apply the results exclusively on symbols with no open positions. Through analysis, it was discovered that updating the best EMA values for an open position led to premature position closures, resulting in missed profit opportunities.
- Dashboard - Enable/disable trading in a time-frame - Previously, disabling the bot on a particular timeframe would result in open positions on that same timeframe becoming stuck, necessitating manual forced closing to close them; otherwise, they would remain open indefinitely. With this update, while the bot on the disabled timeframe will refrain from initiating new positions, it will still actively seek to sell existing positions based on the established sell strategy conditions.
- Trading - Telegram - The messages indicating 'Sell/Buy condition not fulfilled' now include the pair of EMAs that were used to determine the condition.
### Fixed
- Dashboard - Backtesting Trades - Due to the daily occurrence of backtesting, the last trade's end date differed, resulting in duplicated trades and inaccurate data for analysis. To ensure the most up-to-date backtesting trade results, previous data is now replaced with the most recent data. 
- Trading - Auto Switch - Min position size is now being updated

## [2024-03-29]
 
### Added
- Dashboard - Backtesting Results - Filters for start date, end date, use top performance symbols and return percentage > 0.  
### Changed
- 
### Fixed
- 

## [2024-03-17]
 
### Added
- Dashboard - Settings - Added 2 more take profit levels. TP3 and TP4.
- Dashboard - Backtesting Results - Backtesting Trades - Trades added to show the return percentage by levels for every backtesting trade. This can be usefull to decide the values to insert on the Take Profit levels.  
- Dashboard - Settings - Bot Prefix - When there are multiple instances of BEC running in the same server, the prefix is useful to distinguish which BEC the telegram message belongs to.
- Dashboard - Settings - Max Number Open Positions - Displays a caption that gives usefull information regarding the calculation on the position value for the next position.
- Dashboard - Locked Values - Added the option to release a single or multiple locked values.  
### Changed
- Dashboard - Unrealized PnL - Shows ocupied and Max Number Open Positions on The Unrealized PnL Total grid.  
- Trading - When selling a position, partial or full, if the value is below minimal required by the exchange it will throw a custom message instead of a error code message.
### Fixed
- Dashboard - Realized PnL - Exit reason column size adjusted to show full text
- BEC Update - Avoid removing backtesting html and csv files when updating BEC to newer versions 

## [2024-03-03]
 
### Added
- 
### Changed
-  
### Fixed
- General - Fix for the error: BUY create_order - TypeError(float() argument must be a string or a real number, not NoneType)

## [2024-03-02]
 
### Added
- 
### Changed
-  
### Fixed
- Dashboard - Settings - Locked Values - Was not locking values when enabled.

## [2024-02-23]
 
### Added
- Dashboard - Settings - Locked Values - When enabled, means that any amount obtained from partially selling a position will be temporarily locked and cannot be used to purchase another position until the entire position is sold. When disabled, partial sales can be freely reinvested into new positions. It's important to note that when disabled it may increase the risk of larger position amounts, as funds from partial sales may be immediately reinvested without reservation.
- Dashboard - Unrealized PnL - Position_Value column added. We had Qty and Buy_Price, why not multiply both :)
- Dashboard - Realized PnL - Buy_Position_Value and Sell_Position_Value columns added. We had Qty and Price, why not multiply both :)
### Changed
-  
### Fixed
- Dashboard - Realized PnL - PnL_Perc and PnL_Value were not correctly ordered when user clicked on column header   

## [2024-02-17]
 
### Added
-  
### Changed
-  
### Fixed
- Trading - When profit levels were triggered, the PnL value was not being updated immediately after. 
- Backtesting - After backtesting calculation, the symbols in table Symbols_To_Calc were not being set as completed.  

## [2024-02-06]
 
### Added
-  
### Changed
-  
### Fixed
- Backtesting - variable name pSymbol was not defined.

## [2024-01-25]
 
### Added
-  
### Changed
-  
### Fixed
- General - Technicals - SMA and EMA values now are more accurate and match those used on TradingView. The main difference is that we are getting more historical price data like we do on backtesting.

## [2024-01-24]
 
### Added
-  
### Changed
-  
### Fixed
- General - Trade - Some BEC instances were opening positions while others don't. Data collection doesn't always coincide precisely with the closing time of a candle. As a result, the last row in our candle dataset represents the most current price information. This becomes significant when applying technical analysis, as it directly influences the accuracy of metrics and indicators. The implications extend to the decision-making process for buying or selling, making it essential to account for the real-time nature of the last row in our data. So, now we are now making sure the last row of the dataset is the one from the last candle close. 
- General - Positions table had duplicated rows for the same symbol and time frame. This happened due to getting backtesting results without filtering the strategy.
- General - Technicals - SMA and EMA values now are more accurate and match those used on TradingView. The main difference is that we are getting more historical price data like we do on backtesting.

## [2024-01-22]
 
### Added
-  
### Changed
-  
### Fixed
- General - Best EMA values missing - Backtesting_Results table constraint fixed. It was missing the Strategy_Id as Unique. 

## [2024-01-19]
 
### Added
-  Backtesting - On our daily backtesting, we are now backtesting all Strategies and not only the one being used. With this we are able to compare the results from the used strategy with those strategies not in use.
### Changed
- Telegram - Take Profit level achieved - the sell order message now includes not only TP level % Pnl but also position amount %.     
- Dashboard - Backtesting Results - Backtesting HTML and csv results now have string Open instead of path to file. 
### Fixed
- 

## [2024-01-12]
 
### Added
- Dashboard - Backtesting Results - HTML and CSV link to get statistics and trades for the best strategy results  
### Changed
- Dashboard - Settings - Visual components adjustments
- Telegram - When closing position, partial or full, more info was added to related telegram messages.
- Dashboard - RPS% - Remaining Position Size column - moved in the grid for easier reading on mobile
### Fixed
- Dashboard - Settings - Sometimes settings changes were not being saved 

## [2023-12-22]
 
### Added
- Dashboard - Settings - Added Multi strategy option. There are 3 strategies for USDT and 2 strategies for BTC. There is also a Auto Switch to trade against USDT or BTC. If activated, when BTC is in a bullish or accumulation phase (price above DSMA50 and DSMA200) will convert all assests to BTC and trade against BTC, or else when BTC is in a bear phase will convert all assets to USDT and trade against USDT.  
- Dashboard - Unrealized PnL - Force Selling - you can now sell a position percentage. Before you could only sell full position.
- Dashboard - Settings - Implemented a two-tiered take-profit system as a risk control feature. If the profit percentage reaches the specified level, a percentage of the position will be sold.
- Dashboard - Backtesting Results - renamed tab from Best Ema to Backtesting Results. Filter by strategies and symbols to compare results.
### Changed
- Dashboard - renamed Dashboard python file from pnl.py to dashboard.py. Make sure to change your cronjob. See installation instructions [here](https://docs.google.com/document/d/1ERtxjcdrznMWXragmBh5ZimIn6_PGn2sde0j_x4CktA/edit?usp=sharing) for details. 
### Fixed
- Dashboard - Daily balance Snapshot calculation.

## [2023-09-27]
 
### Added
- Signals - Super-RSI - Added BTC and ETH to calculate in each iteration. Even if they are not in an open position.
### Changed
-
### Fixed
-    

## [2023-09-15]
 
### Added
- Dashboard - Unrealized PnL - added Date to show when position was opened
- Dashboard - Daily Account Balance now also in BTC. Was only in USD. Useful if you are more interested in accumulating satoshi rather than US dollars.
### Changed
- Dashboard - Settings - Trade against - removed BUSD option since it is going to be delisted. Check official announcement https://www.binance.com/en/support/announcement/binance-encourages-users-to-convert-busd-to-other-stablecoins-prior-to-february-2024-d392843e81fd4bc3a5f7e219aa01f34d 
- Dashboard - Unrealized PnL - Buy_Price with increased decimal precision to make sure complete number is shown.    
- Market Phases - removed trade against input argument. It is getting from config file. This is useful to apply the correct trade against when changing trade against on settings. Previously there was a need to change the call for the symbols_by_market_phase.py in the cron jobs.
- Backtest - EMAs with steps of 10 instead of 5. The idea is to avoid overfitting and decrease duration of the daily backtests.
General - create balance snapshot - went from occurring every time the bot runs to when it calculates market phases. So now it only happens once a day.
### Fixed
- Dashboard - Realized PnL - Error fix when Buy_Price is None    

## [2023-09-08]
 
### Added
- Dashboard - Realized PnL - Added Buy_Price, Buy_Date, Buy_Qty to easily check buy and sell order details.
- Settings - When changing Trading Against (only stables for now), for example from BUSD to USDT, it is now able to deal with a buy position in BUSD and sell it in USDT.   
### Changed
 - 
### Fixed
- Dashboard - Top Performers - Download top perf to TradingView is now using correct trade against symbol. The issue occurred when changing trade against. 
- Database - When position sold was not cleaning the Buy_Order_Id   

## [2023-07-27]
 
### Added
- Dashboard - Realized PnL - Show EMA fast and EMA slow values. 
### Changed
- 
### Fixed
- General - fix bug when calculating position duration due to position open date using milliseconds or just seconds 

## [2023-07-21]
 
### Added
- Dashboard - Added update feature. Easy way to update BEC to most recent version. 
### Changed
- Dashboard - About information updated
### Fixed
-

## [2023-07-20]
 
### Added
-
### Changed
- Dashboard - Top performers description update
- General - Avoid quote order qty order if not supported
### Fixed
- Signals - Fix symbol uppercase
- General - Fix error message on getting binance historical chart data

## [2023-07-17]
 
### Added
-
### Changed
- 
### Fixed
- General - Makes 3 attempts to get binance historical chart data.


## [2023-07-07]
 
### Added
-
### Changed
- General - The Scheduler is still under development, so balances are still calculated at the end of each bot run.
### Fixed
- Dashboard - Realized and Unrealized profits - PnL_Values with 8 decimals places if trading against BTC 

## [2023-06-27]
 
### Added
- Scheduler - Scheduler will be responsable to run bot on each time frame, market phases and signals at the correct time using UTC timezone.
- Dashboard - Top performers are now saved for historical purpose. Useful for finding out which symbols spend the most number of days in the bullish or accumulating phase. 
### Changed
- General - avoid error message in telegram if error is related to non-existing trading pair 
- Dashboard - Auto adjust height on chart asset balances
- Dashboard - Current Total Balance - display value
- General - Code adaptation to use scheduler
### Fixed
- Dashboard - Top Performers - display the prices with 8 decimal places 
- Dashboard - Balances - avoid error if balances table is empty; refresh button to create balance snapshot
- Dashboard - User reset password fix

## [2023-05-19]
 
### Added
- Dashboard - Total Balance and Asset Balances - get data from last 7d, 30d, 90d, YTD and All-Time
- Dashboard - Top Performers - Download as a TradingView List
- Dashboard - Unrealized PnL - Show ema_slow and ema_fast columns
- Database - csv_to_sqlite.py file update with step-by-step to migrate BEC from csv to sqlite database
### Changed
- Dashboard - Realized PnL - format decimal places on PnL_Perc and PnL_Value columns
- General - Updated files sctructure and number of telegram bots was reduced 
### Fixed
- Database - Ignore when there is no new data to add to balances table

## [2023-05-05]
 
### Added
- Dashboard - user login
- Dashboard - blacklist grid editable
- Dashboard - Settings tab to adjust bot settings
- Dashboard - Charts  - Assets balances and Total USD balance 
### Changed
- Dashboard - web dashboard no longer supports multiple bots with different trading pairs. Instead, each bot/trading pair now has its own dashboard.  
### Fixed
- 

## [2023-04-18]
 
### Added
- Sqlite database. Migration from csv files to database.  
- Dashboad - force exit position; show top performers, blacklist and Best Ema
### Changed
- 
### Fixed
- 

## [2023-04-04]
 
### Added
- 
### Changed
- Web dashboard - support for multiple bots. Side panel to choose which bot you want to get data from. Bots must all be located in the same parent folder.
### Fixed
- 

## [2023-03-31]
 
### Added
- PnL analysis web dashboard
### Changed
- 
### Fixed
- Fulfill currentPrice when buy position to make sure PnL is showing correct results

## [2023-03-21]
 
### Added
- PnL analysis for closed positions within a year/month and current open positions
### Changed
- 
### Fixed
- PnL value - decimal values corrected
- TradingView import list with symbols in position

## [2023-03-13]
 
### Added
-
### Changed
- set pandas display.precision to 8. Useful when trading against BTC
- execution time format d h m s
### Fixed
- round values to n decimals depending on trade against.


## [2023-03-05]
 
### Added
- TradingView watchlist file with top performers to import to TradingView  
### Changed
- Calculate the best ema for top performers and also for those where we have positions and are no longer top performers
### Fixed
- 

## [2023-03-03]
 
### Added
- Trading - Trade against BTC 
- Risk Management - set stop loss percentage 
### Changed
- Backtesting - runs backtesting on a daily basis for all top performers. This will constantly adjust best ema pairs.
- Trading - print opened and closed positions     
- Market Phases - removed best performers numbers column. This list is automatically ordered from the best to the worst performer.  
### Fixed
- Some message exceptions from Binance API were not possible to send by telegram  
 
