-- ECON 3895 warehouse schema (DuckDB).
--
-- Every table here is REBUILDABLE FROM raw/ (§0.1). Natural primary keys plus
-- upserts make each loader idempotent (§0.4) -- re-running a loader over the
-- same raw input must not duplicate a row.
--
-- Prices: Kalshi's v2 API returns decimal-dollar STRINGS ("0.8400"), not integer
-- cents, and advertises a price_level_structure that may go sub-penny. They are
-- stored as DECIMAL(9,4) probabilities in [0,1], never as INTEGER cents.

-- ---------------------------------------------------------------- kalshi ---
CREATE TABLE IF NOT EXISTS kalshi_markets (
    market_ticker        VARCHAR PRIMARY KEY,
    event_ticker         VARCHAR NOT NULL,
    series_ticker        VARCHAR NOT NULL,
    league               VARCHAR NOT NULL,
    team_code            VARCHAR,          -- raw suffix off the market ticker
    team_id              VARCHAR,          -- canonical, via teams.csv
    opponent_id          VARCHAR,
    event_title          VARCHAR,
    event_sub_title      VARCHAR,
    ticker_date_et       DATE,             -- parsed from the event ticker only
    market_type          VARCHAR,
    status               VARCHAR,
    open_time_utc        TIMESTAMP,
    close_time_utc       TIMESTAMP,
    expiration_time_utc  TIMESTAMP,
    -- Kalshi's own kickoff-ish field. NOT trusted as commence_time: observed
    -- equal to expected_expiration_time (game END) on some events and to the
    -- close instant on others. The Odds API commence_time is authoritative.
    occurrence_utc       TIMESTAMP,
    first_seen_utc       TIMESTAMP NOT NULL,
    last_seen_utc        TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS kalshi_quotes (
    market_ticker   VARCHAR NOT NULL,
    observed_utc    TIMESTAMP NOT NULL,
    yes_bid         DECIMAL(9,4),
    yes_ask         DECIMAL(9,4),
    no_bid          DECIMAL(9,4),
    no_ask          DECIMAL(9,4),
    last_price      DECIMAL(9,4),
    previous_price  DECIMAL(9,4),
    yes_bid_size    DOUBLE,
    yes_ask_size    DOUBLE,
    volume          DOUBLE,
    volume_24h      DOUBLE,
    open_interest   DOUBLE,
    liquidity       DOUBLE,
    status          VARCHAR,
    PRIMARY KEY (market_ticker, observed_utc)
);

CREATE TABLE IF NOT EXISTS kalshi_candles (
    market_ticker  VARCHAR NOT NULL,
    period_start   TIMESTAMP NOT NULL,
    interval_min   INTEGER NOT NULL,
    open_p         DECIMAL(9,4),
    high_p         DECIMAL(9,4),
    low_p          DECIMAL(9,4),
    close_p        DECIMAL(9,4),
    yes_bid_close  DECIMAL(9,4),
    yes_ask_close  DECIMAL(9,4),
    volume         DOUBLE,
    open_interest  DOUBLE,
    PRIMARY KEY (market_ticker, period_start, interval_min)
);

CREATE TABLE IF NOT EXISTS kalshi_settlements (
    market_ticker    VARCHAR PRIMARY KEY,
    result           VARCHAR,          -- 'yes' | 'no' | 'scalar' (a tie)
    settlement_value DECIMAL(9,4),     -- 0.5000 for a scalar/tie settlement
    -- 1.0 win, 0.0 loss, 0.5 tie. A FLOAT, not a BOOLEAN: NFL ties settle
    -- 'scalar' at $0.50 per side (verified: KXNFLGAME-26AUG13INDNE, 2026-08-13).
    outcome_win      DECIMAL(3,2),
    settled_at_utc   TIMESTAMP,
    status           VARCHAR
);

-- ------------------------------------------------------------ sportsbook ---
CREATE TABLE IF NOT EXISTS odds_events (
    odds_event_id     VARCHAR PRIMARY KEY,
    league            VARCHAR NOT NULL,
    sport_key         VARCHAR NOT NULL,
    commence_utc      TIMESTAMP NOT NULL,   -- AUTHORITATIVE kickoff
    game_date_et      DATE NOT NULL,        -- computed once, stored (§0.3)
    home_team_raw     VARCHAR NOT NULL,
    away_team_raw     VARCHAR NOT NULL,
    home_team_id      VARCHAR,
    away_team_id      VARCHAR,
    first_seen_utc    TIMESTAMP NOT NULL,
    last_seen_utc     TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS book_quotes (
    odds_event_id  VARCHAR NOT NULL,
    book_key       VARCHAR NOT NULL,
    team_id        VARCHAR NOT NULL,
    observed_utc   TIMESTAMP NOT NULL,   -- our capture instant
    book_update_utc TIMESTAMP,           -- the book's own last_update
    american       INTEGER NOT NULL,     -- raw; de-vig at analysis time (§4)
    implied_raw    DOUBLE NOT NULL,      -- 1/decimal, still carrying the vig
    PRIMARY KEY (odds_event_id, book_key, team_id, observed_utc)
);

-- ---------------------------------------------------------------- scores ---
CREATE TABLE IF NOT EXISTS game_results (
    result_uid     VARCHAR PRIMARY KEY,  -- source-scoped natural key
    source         VARCHAR NOT NULL,
    league         VARCHAR NOT NULL,
    game_date_et   DATE NOT NULL,
    commence_utc   TIMESTAMP,
    home_team_id   VARCHAR NOT NULL,
    away_team_id   VARCHAR NOT NULL,
    home_score     INTEGER,
    away_score     INTEGER,
    completed      BOOLEAN,
    winner_id      VARCHAR,              -- NULL when tied
    is_tie         BOOLEAN,
    observed_utc   TIMESTAMP NOT NULL
);

-- ------------------------------------------------------------- crosswalk ---
CREATE TABLE IF NOT EXISTS game_crosswalk (
    game_uid         VARCHAR PRIMARY KEY,
    league           VARCHAR NOT NULL,
    game_date_et     DATE NOT NULL,
    commence_utc     TIMESTAMP,
    team_lo          VARCHAR NOT NULL,
    team_hi          VARCHAR NOT NULL,
    home_team_id     VARCHAR,
    away_team_id     VARCHAR,
    is_neutral_site  BOOLEAN DEFAULT FALSE,
    kalshi_event_ticker VARCHAR,
    odds_event_id    VARCHAR,
    -- 1 exact | 2 date-shifted (postponement) | 3 ambiguous | 4 unmatched
    match_tier       INTEGER NOT NULL,
    date_delta_days  INTEGER,
    unmatched_side   VARCHAR,            -- 'kalshi' | 'odds' | NULL
    raw_kalshi       VARCHAR,            -- the strings that failed, for §6.3
    raw_odds         VARCHAR,
    matched_at_utc   TIMESTAMP NOT NULL
);

-- ------------------------------------------------------------ deliverable --
CREATE TABLE IF NOT EXISTS paired_closing (
    game_uid            VARCHAR NOT NULL,
    league              VARCHAR NOT NULL,
    game_date_et        DATE NOT NULL,
    commence_utc        TIMESTAMP NOT NULL,
    closing_offset_min  INTEGER NOT NULL,   -- which cutoff produced this row
    team_id             VARCHAR NOT NULL,
    opponent_id         VARCHAR NOT NULL,
    is_home             BOOLEAN,
    is_neutral_site     BOOLEAN,

    kalshi_ticker       VARCHAR,
    kalshi_close_price  DECIMAL(9,4),
    kalshi_close_ts     TIMESTAMP,
    kalshi_yes_bid      DECIMAL(9,4),
    kalshi_yes_ask      DECIMAL(9,4),
    kalshi_spread       DECIMAL(9,4),       -- ask - bid, in dollars not cents
    kalshi_lag_min      DOUBLE,             -- cutoff - close_ts, in minutes
    -- 'poll' (live 5-min snapshot) or 'candle' (retroactive 1-min bar).
    -- A candle-derived close is minute-resolution and recoverable after
    -- the fact; a polled one exists only if the collector was running.
    kalshi_close_src    VARCHAR,

    book_key            VARCHAR,
    book_close_american INTEGER,
    book_close_ts       TIMESTAMP,
    book_implied_raw    DOUBLE,
    book_implied_devig  DOUBLE,             -- multiplicative (Shin left to R)
    book_overround      DOUBLE,
    book_lag_min        DOUBLE,
    n_books             INTEGER,            -- books quoting inside the window
    consensus_devig     DOUBLE,             -- median across n_books

    outcome_win         DECIMAL(3,2),       -- 1 / 0 / 0.5 (tie)
    settled_at          TIMESTAMP,
    settlement_agrees   BOOLEAN,            -- Kalshi vs independent scores
    match_tier          INTEGER,
    built_at_utc        TIMESTAMP NOT NULL,
    PRIMARY KEY (game_uid, team_id, closing_offset_min)
);

-- --------------------------------------------------------------- run log ---
CREATE TABLE IF NOT EXISTS collector_runs (
    started_utc   TIMESTAMP NOT NULL,
    finished_utc  TIMESTAMP,
    collector     VARCHAR NOT NULL,
    exit_code     INTEGER,
    duration_s    DOUBLE,
    records       BIGINT,
    files         BIGINT,
    note          VARCHAR,
    PRIMARY KEY (collector, started_utc)
);

-- Records every assertion run by build_paired, pass or fail, so a failing
-- build leaves evidence behind instead of only a traceback.
CREATE TABLE IF NOT EXISTS build_assertions (
    built_at_utc  TIMESTAMP NOT NULL,
    stage         VARCHAR NOT NULL,
    assertion     VARCHAR NOT NULL,
    passed        BOOLEAN NOT NULL,
    n_violations  BIGINT,
    detail        VARCHAR
);

-- Added after the fact; CREATE TABLE IF NOT EXISTS will not touch an
-- existing table, so the column is also added explicitly.
ALTER TABLE paired_closing ADD COLUMN IF NOT EXISTS kalshi_close_src VARCHAR;
