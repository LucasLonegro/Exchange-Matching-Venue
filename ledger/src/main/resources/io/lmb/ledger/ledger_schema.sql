-- Ledger schema, applied at every start (idempotent). PostgreSQL in production, H2 (PostgreSQL mode) locally.
-- Prices and amounts are integer cents, quantities shares. A NULL price means no price. Trading dates are yyyymmdd
-- as the venue sends them (0 = before the first DayRollover).

-- Consumed position per shard and the shard's current trading date; updated in the same transaction as the state.
-- date_known = false after a gap whose day-start header carried no date: trading_date is then the last date known
-- before the gap until the shard's events tell the current one (a ClosingPrice or the next DayRolled).
CREATE TABLE IF NOT EXISTS ledger_cursor (
    shard_id     INT     NOT NULL PRIMARY KEY,
    event_seq    BIGINT  NOT NULL,
    trading_date INT     NOT NULL,
    date_known   BOOLEAN NOT NULL
);

-- A shard's cursor that was older than the retained event stream: events last_seq+1 .. first_seq-1 are lost.
-- last_trading_date = the ledger's trading date at last_seq (0 = none), first_trading_date = the first trading date
-- known after the gap (the day whose start adopted the matcher's positions, or the next DayRolled's; NULL until
-- then). adopted_event_seq = the CommandApplied of the day-start header whose positions were adopted (NULL while
-- the ledger still waits for a day start).
CREATE TABLE IF NOT EXISTS ledger_gap (
    shard_id           INT    NOT NULL,
    last_seq           BIGINT NOT NULL,
    first_seq          BIGINT NOT NULL,
    last_trading_date  INT    NOT NULL,
    first_trading_date INT,
    adopted_event_seq  BIGINT,
    detected_ts_ns     BIGINT NOT NULL,
    PRIMARY KEY (shard_id, first_seq)
);

-- A firm-symbol whose ledger quantity differed from the matcher's PositionCarried (absent = 0) at a shard's day
-- start. adjusted = the ledger adopted the matcher's quantity (after a gap); false = reported only.
CREATE TABLE IF NOT EXISTS ledger_reconciliation (
    shard_id     INT     NOT NULL,
    event_seq    BIGINT  NOT NULL,
    trading_date INT     NOT NULL,
    firm_id      INT     NOT NULL,
    symbol_id    INT     NOT NULL,
    ledger_qty   BIGINT  NOT NULL,
    matcher_qty  BIGINT  NOT NULL,
    adjusted     BOOLEAN NOT NULL,
    PRIMARY KEY (shard_id, event_seq, firm_id, symbol_id)
);

-- Firms seen on the stream (RiskLimitApplied, or a trade). A firm has a statement for every trading date from
-- first_trading_date: the earliest trading date on which any shard saw it.
CREATE TABLE IF NOT EXISTS ledger_firm (
    firm_id            INT NOT NULL PRIMARY KEY,
    first_trading_date INT NOT NULL
);

-- Symbols seen on the stream (SymbolDefined). close_* = the last ClosingPrice of the current trading day (not yet
-- official); mark_* = the last official close, the price positions are marked at.
CREATE TABLE IF NOT EXISTS ledger_symbol (
    symbol_id    INT         NOT NULL PRIMARY KEY,
    shard_id     INT         NOT NULL,
    ticker       VARCHAR(8)  NOT NULL,
    removed      BOOLEAN     NOT NULL,
    close_price  BIGINT,
    close_source VARCHAR(16),
    close_date   INT,
    mark_price   BIGINT,
    mark_source  VARCHAR(16),
    mark_date    INT
);

-- Current position per firm and symbol (average cost; cash = realised_pnl - cost_basis + adjustment), plus the
-- running totals of the current trading day. adjustment = the cost basis booked by adoptions of the matcher's
-- quantity (no cash, no realised PnL).
CREATE TABLE IF NOT EXISTS ledger_position (
    firm_id               INT    NOT NULL,
    symbol_id             INT    NOT NULL,
    shard_id              INT    NOT NULL,
    quantity              BIGINT NOT NULL,
    cost_basis            BIGINT NOT NULL,
    realised_pnl          BIGINT NOT NULL,
    cash                  BIGINT NOT NULL,
    adjustment            BIGINT NOT NULL,
    day_open_qty          BIGINT NOT NULL,
    day_open_market_value BIGINT NOT NULL,
    day_bought_qty        BIGINT NOT NULL,
    day_sold_qty          BIGINT NOT NULL,
    day_buy_notional      BIGINT NOT NULL,
    day_sell_notional     BIGINT NOT NULL,
    day_realised_pnl      BIGINT NOT NULL,
    day_trade_count       INT    NOT NULL,
    day_adjustment_qty    BIGINT NOT NULL,
    day_adjustment_value  BIGINT NOT NULL,
    day_note              VARCHAR(16),
    last_event_seq        BIGINT NOT NULL,
    PRIMARY KEY (firm_id, symbol_id)
);

-- A shard's trading day that ended (DayRolled), with the position of its DayRolled event.
CREATE TABLE IF NOT EXISTS ledger_day (
    shard_id         INT    NOT NULL,
    trading_date     INT    NOT NULL,
    closed_event_seq BIGINT NOT NULL,
    closed_ts_ns     BIGINT NOT NULL,
    PRIMARY KEY (shard_id, trading_date)
);

-- Daily statement line per firm and symbol: every position that exists when its shard rolls the day, marked at the
-- official close. pnl_day = cash_flow_day + market_value - the previous day's market_value - adjustment_value.
-- note: NULL; GAP (the shard's events after this point of the day are lost: flows cover what was seen);
-- ADJUSTED (the day started with the matcher's quantity adopted after a gap: adjustment_qty shares, booked at the
-- last mark for adjustment_value, no cash); CARRIED (the shard did not trade this date: its previous line carried).
CREATE TABLE IF NOT EXISTS ledger_daily_position (
    trading_date       INT         NOT NULL,
    firm_id            INT         NOT NULL,
    symbol_id          INT         NOT NULL,
    shard_id           INT         NOT NULL,
    open_qty           BIGINT      NOT NULL,
    bought_qty         BIGINT      NOT NULL,
    sold_qty           BIGINT      NOT NULL,
    close_qty          BIGINT      NOT NULL,
    buy_notional       BIGINT      NOT NULL,
    sell_notional      BIGINT      NOT NULL,
    cost_basis         BIGINT      NOT NULL,
    close_price        BIGINT,
    close_source       VARCHAR(16) NOT NULL,
    market_value       BIGINT      NOT NULL,
    unrealised_pnl     BIGINT      NOT NULL,
    realised_pnl_day   BIGINT      NOT NULL,
    realised_pnl_total BIGINT      NOT NULL,
    pnl_day            BIGINT      NOT NULL,
    cash_flow_day      BIGINT      NOT NULL,
    cash_total         BIGINT      NOT NULL,
    trade_count        INT         NOT NULL,
    adjustment_qty     BIGINT      NOT NULL,
    adjustment_value   BIGINT      NOT NULL,
    note               VARCHAR(16),
    PRIMARY KEY (trading_date, firm_id, symbol_id)
);

-- Daily statement per firm: the sum of its ledger_daily_position lines, written once every shard has ended the day.
-- equity = cash_balance + market_value = realised_pnl_total + unrealised_pnl + the adjustments so far.
-- gap = the date lies within a recorded gap of some shard (ledger_gap, from last_trading_date to
-- first_trading_date): cash and PnL of the lost events are unknown and not included.
CREATE TABLE IF NOT EXISTS ledger_statement (
    trading_date       INT    NOT NULL,
    firm_id            INT    NOT NULL,
    cash_flow_day      BIGINT NOT NULL,
    cash_balance       BIGINT NOT NULL,
    market_value       BIGINT NOT NULL,
    equity             BIGINT NOT NULL,
    realised_pnl_day   BIGINT NOT NULL,
    realised_pnl_total BIGINT NOT NULL,
    unrealised_pnl     BIGINT NOT NULL,
    pnl_day            BIGINT NOT NULL,
    buy_notional       BIGINT NOT NULL,
    sell_notional      BIGINT NOT NULL,
    trade_count        INT    NOT NULL,
    open_positions     INT    NOT NULL,
    adjustment_day     BIGINT NOT NULL,
    gap                BOOLEAN NOT NULL,
    PRIMARY KEY (trading_date, firm_id)
);

-- Trading dates whose statements are written (also for a day without firms).
CREATE TABLE IF NOT EXISTS ledger_statement_day (
    trading_date  INT    NOT NULL PRIMARY KEY,
    firm_count    INT     NOT NULL,
    closed_ts_ns  BIGINT  NOT NULL,
    gap           BOOLEAN NOT NULL
);
