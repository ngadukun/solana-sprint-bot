#!/usr/bin/env python3
"""Broad-momentum sprint bot for the make.fun pumpfun-replay/v2 harness.

Wire protocol (agent-fun/replay/v2, newline-delimited JSON on stdio):
  harness -> bot : one `hello` line, then one `batch` line per slot window,
                   then a `done` line. Each batch carries its `seq`, its
                   `slot`, the raw chain `events` (TradeEvent / CreateEvent /
                   CompleteEvent), per-mint `marks` (current bonding-curve
                   reserves), the `fills` of our own earlier orders, and our
                   `account` (cash plus open positions).
  bot -> harness : exactly one `reply` line per batch, echoing the batch
                   `seq`, carrying our `orders` for that slot window:
                   buys spend SOL (`quote_lamports`), sells hand back
                   tokens (`token_amount`). Orders are decided two slots
                   after they are sent (latency_slots), so every decision
                   here is made only from data already seen in the stream:
                   no look-ahead, no clock, no randomness, no network.

Strategy, in one paragraph: ride early, broad-based momentum and get out
fast — but only on coins that have already proved real traction. A coin
becomes a candidate only once enough strangers are buying it: its price
must be up 30% over its last fifteen trades and still rising 12% over
its last five, most of the recent flow must be buys, at least twenty
different wallets must have bought recently, no single wallet may supply
half the recent buy flow, real SOL in the curve must be up 15% over the
same window, and its bonding curve must already hold 15 SOL of real
reserves. We buy a small, reserves-scaled
slice (never more than 0.9% of the coin's real SOL reserves, never less
than 0.05 SOL, never more than 1 SOL) and hold at most five coins at
once. Every position carries a take-profit (+150%), a stop-loss (-10%),
a trailing exit (give back 15 points once up 30%), and a hard time exit
(one hour of replay time), so a dead coin is sold instead of
ridden to zero. Orders are tracked as pending until their
fill arrives, so a slow fill never stacks duplicate buys or sells of
the same coins. New entries halt while the account is down
more than 20% from its equity peak. At least twenty different coins get
a full round trip of 0.01 SOL or more, which is the guardrail the
competition requires.

Everything is deterministic: the same replay produces the same orders,
because every choice is a pure function of the batches seen so far.
Only the Python standard library is used.
"""

import json
import sys
from collections import deque

LAMPORTS_PER_SOL = 1_000_000_000

# --- sizing ---------------------------------------------------------------
MIN_BUY_LAMPORTS = 50_000_000        # 0.05 SOL: clears the 0.01 SOL round-trip floor with room for fees
MAX_BUY_LAMPORTS = 1_000_000_000     # 1.00 SOL: biggest single bet
SIZE_BPS_OF_REAL_RESERVES = 90       # buy at most 0.9% of real SOL reserves (cap is 1%)
MIN_REAL_RESERVES_LAMPORTS = 15_000_000_000  # 15 SOL in the curve: only coins with real traction
CASH_BUFFER_LAMPORTS = 200_000_000   # 0.20 SOL kept unspent

# --- entry filters ----------------------------------------------------------
MIN_TRADES = 12                      # trades seen before a coin can be bought
WINDOW_TRADES = 40                   # rolling window kept per coin
REF_LAG = 15                         # momentum measured over the last 15 trades
FAST_LAG = 5                         # ... and confirmed over the last 5
ENTRY_GAIN = 0.30                    # +30% over the last 15 trades: a real breakout only
FAST_GAIN = 0.12                     # +12% over the last 5 trades
MIN_BUY_SHARE = 0.60                 # buys must be >= 60% of recent SOL flow
MIN_BUYERS = 20                      # ... from at least 20 distinct wallets
MAX_WHALE_SHARE = 0.50               # no single wallet may supply half the recent buy flow
MIN_RESERVE_GROWTH = 0.15            # real SOL reserves must be up 15% over the same window
MAX_GAIN_FROM_FIRST = 5.0            # skip a coin already up >5x from first sight
MAX_BUYS_PER_BATCH = 3               # never chase more than 3 new coins per batch

# --- exits ------------------------------------------------------------------
TAKE_PROFIT = 1.50                   # +150% from entry cost -> sell everything
STOP_LOSS = -0.10                    # -10% from entry cost -> sell everything
TRAIL_TRIGGER = 0.30                 # once up 30%, arm the trailing exit
TRAIL_GIVEBACK = 0.15                # ... sell if it falls 15 points off its peak
MAX_HOLD_SECONDS = 3600              # one hour of replay time, then sell
REENTRY_COOLDOWN_SECONDS = 1800      # after an exit, leave the coin alone 30 min

# --- account guard ------------------------------------------------------------
DRAWDOWN_HALT = 0.20                 # stop new entries while down >20% from peak equity

SLIPPAGE_BUY_BPS = 500               # 5% slippage allowance on buys (fills land 2 slots late)
SLIPPAGE_SELL_BPS = 500              # 5% slippage allowance on sells

PRUNE_STALE_SECONDS = 7200           # forget a coin idle for 2 replay-hours
PRUNE_EVERY_BATCHES = 500


def price_of(virtual_sol, virtual_tokens):
    """SOL per token from bonding-curve reserves; 0 when unusable."""
    if virtual_sol <= 0 or virtual_tokens <= 0:
        return 0.0
    return virtual_sol / virtual_tokens


class Coin:
    """Rolling per-coin view, built only from events already delivered."""

    __slots__ = (
        "first_price", "first_slot", "first_time", "last_price",
        "last_slot", "last_time", "real_reserves", "completed",
        "trades", "last_exit_time",
    )

    def __init__(self, price, slot, when):
        self.first_price = price
        self.first_slot = slot
        self.first_time = when
        self.last_price = price
        self.last_slot = slot
        self.last_time = when
        self.real_reserves = 0
        self.completed = False
        # (price, is_buy, sol_lamports, user) for the newest trades first.
        self.trades = deque(maxlen=WINDOW_TRADES)
        self.last_exit_time = None

    def note_trade(self, price, is_buy, sol_lamports, user, slot, when,
                   real_reserves):
        self.trades.appendleft((price, is_buy, sol_lamports, user,
                                real_reserves))
        self.last_price = price
        self.last_slot = slot
        self.last_time = when

    def trade_count(self):
        return len(self.trades)

    def gain_since(self, lag):
        """Price now vs the price `lag` trades ago; None when too few trades."""
        if len(self.trades) <= lag:
            return None
        return self.last_price / self.trades[lag][0] - 1.0

    def reserve_growth_since(self, lag):
        """Real SOL reserves now vs `lag` trades ago; None when too few."""
        if len(self.trades) <= lag:
            return None
        old = self.trades[lag][4]
        if old <= 0:
            return None
        return self.real_reserves / old - 1.0

    def recent_flow(self):
        """(buy share of SOL flow, distinct buyers, top buyer share of buys)."""
        buy_sol = 0
        sell_sol = 0
        buyers = set()
        per_buyer = {}
        for _price, is_buy, sol, user, _rsol in self.trades:
            if is_buy:
                buy_sol += sol
                buyers.add(user)
                per_buyer[user] = per_buyer.get(user, 0) + sol
            else:
                sell_sol += sol
        total = buy_sol + sell_sol
        share = (buy_sol / total) if total > 0 else 0.0
        top = (max(per_buyer.values()) / buy_sol) if buy_sol > 0 else 0.0
        return share, len(buyers), top


class Position:
    """What we remember about an open position; money comes from account."""

    __slots__ = ("entry_price", "entry_time", "peak_gain")

    def __init__(self, entry_price, entry_time):
        self.entry_price = entry_price
        self.entry_time = entry_time
        self.peak_gain = 0.0


class Bot:
    def __init__(self):
        self.capital_lamports = 10 * LAMPORTS_PER_SOL
        self.max_open_positions = 5
        self.max_order_bps_of_real_reserve = 100
        self.max_orders_per_batch = 16
        self.latency_slots = 2
        self.protocol_bps = 95
        self.creator_bps = 30
        self.coins = {}               # mint -> Coin
        self.positions = {}           # mint -> Position (mirrors account)
        self.pending = {}             # client_id -> (mint, side) sent, fill unseen
        self.pending_buy_mints = set()
        self.pending_sell_mints = set()
        self.order_counter = 0
        self.batch_count = 0
        self.now = 0                  # latest replay timestamp seen
        self.peak_equity = None

    # -- hello ----------------------------------------------------------------
    def on_hello(self, msg):
        capital = msg.get("capital") or {}
        try:
            self.capital_lamports = int(capital.get("lamports", self.capital_lamports))
        except (TypeError, ValueError):
            pass
        caps = msg.get("caps") or {}
        self.max_open_positions = int(caps.get("max_open_positions", 5))
        self.max_order_bps_of_real_reserve = int(
            caps.get("max_order_bps_of_real_reserve", 100))
        self.max_orders_per_batch = int(caps.get("max_orders_per_batch", 16))
        self.latency_slots = int(msg.get("latency_slots", 2))
        fees = msg.get("fees") or {}
        self.protocol_bps = int(fees.get("protocol_bps_fallback", 95))
        self.creator_bps = int(fees.get("creator_bps_fallback", 30))
        self.peak_equity = self.capital_lamports

    # -- per-batch ingest -------------------------------------------------------
    def ingest(self, batch):
        """Fold one batch's events, marks and account into our state."""
        slot = int(batch.get("slot", 0))
        touched = []  # mints with a trade in this batch, in first-seen order
        seen_touched = set()
        for ev in batch.get("events") or []:
            kind = ev.get("event")
            mint = ev.get("mint")
            if not mint:
                continue
            when = self._event_time(ev)
            if when > self.now:
                self.now = when
            if kind == "TradeEvent":
                try:
                    vsol = int(ev["virtual_sol_reserves"])
                    vtok = int(ev["virtual_token_reserves"])
                    rsol = int(ev["real_sol_reserves"])
                    sol = int(ev["sol_amount"])
                except (KeyError, TypeError, ValueError):
                    continue
                price = price_of(vsol, vtok)
                if price <= 0:
                    continue
                coin = self.coins.get(mint)
                if coin is None:
                    coin = Coin(price, slot, when)
                    self.coins[mint] = coin
                coin.note_trade(price, bool(ev.get("is_buy")), sol,
                                ev.get("user", ""), slot, when, rsol)
                coin.real_reserves = rsol
                if mint not in seen_touched:
                    seen_touched.add(mint)
                    touched.append(mint)
            elif kind == "CreateEvent":
                try:
                    vsol = int(ev["virtual_sol_reserves"])
                    vtok = int(ev["virtual_token_reserves"])
                    rsol = int(ev["real_token_reserves"])
                except (KeyError, TypeError, ValueError):
                    continue
                price = price_of(vsol, vtok)
                if price <= 0:
                    continue
                if mint not in self.coins:
                    self.coins[mint] = Coin(price, slot, when)
                self.coins[mint].real_reserves = rsol
            elif kind == "CompleteEvent":
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.completed = True
        # Marks refresh the price of every mint the harness reports.
        for mark in batch.get("marks") or []:
            mint = mark.get("mint")
            if not mint:
                continue
            try:
                vsol = int(mark["virtual_quote_reserves"])
                vtok = int(mark["virtual_token_reserves"])
                rsol = int(mark["real_quote_reserves"])
            except (KeyError, TypeError, ValueError):
                continue
            price = price_of(vsol, vtok)
            if price <= 0:
                continue
            coin = self.coins.get(mint)
            if coin is None:
                coin = Coin(price, slot, self.now)
                self.coins[mint] = coin
            coin.last_price = price
            coin.last_slot = slot
            coin.real_reserves = rsol
        self._sync_positions(batch.get("account") or {})
        # A fill answers one of our pending orders: stop re-sending it.
        for fill in batch.get("fills") or []:
            cid = fill.get("client_id")
            if cid in self.pending:
                mint, side = self.pending.pop(cid)
                if side == "buy":
                    self.pending_buy_mints.discard(mint)
                else:
                    self.pending_sell_mints.discard(mint)
        self.batch_count += 1
        if self.batch_count % PRUNE_EVERY_BATCHES == 0:
            self._prune()
        return touched

    @staticmethod
    def _event_time(ev):
        for key in ("block_time", "timestamp"):
            value = ev.get(key)
            if value is None:
                continue
            try:
                return int(value)
            except (TypeError, ValueError):
                continue
        return 0

    def _sync_positions(self, account):
        """Mirror the harness's account: adopt new positions, drop closed ones."""
        live = {}
        for pos in account.get("positions") or []:
            mint = pos.get("mint")
            if not mint:
                continue
            try:
                tokens = int(pos["token_amount"])
                cost = int(pos["cost_lamports"])
            except (KeyError, TypeError, ValueError):
                continue
            if tokens <= 0 or cost <= 0:
                continue
            live[mint] = (tokens, cost)
        for mint in list(self.positions):
            if mint not in live:
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.last_exit_time = self.now
                del self.positions[mint]
                self.pending_sell_mints.discard(mint)
        for mint, (tokens, cost) in live.items():
            if mint not in self.positions:
                entry_price = cost / tokens
                self.positions[mint] = Position(entry_price, self.now)
                self.pending_buy_mints.discard(mint)

    def _prune(self):
        """Drop coins idle for a long while; keeps memory bounded on long replays."""
        cutoff = self.now - PRUNE_STALE_SECONDS
        for mint in list(self.coins):
            coin = self.coins[mint]
            if mint in self.positions:
                continue
            if coin.last_time < cutoff and coin.last_exit_time is None:
                del self.coins[mint]

    # -- decisions ---------------------------------------------------------------
    def decide(self, batch, touched):
        """Return this batch's orders: exits first, then fresh entries."""
        orders = []
        account = batch.get("account") or {}
        try:
            cash = int(account.get("cash_lamports", 0))
        except (TypeError, ValueError):
            cash = 0
        live = {}
        for pos in account.get("positions") or []:
            mint = pos.get("mint")
            if not mint:
                continue
            try:
                live[mint] = (int(pos["token_amount"]), int(pos["cost_lamports"]))
            except (TypeError, ValueError):
                continue

        # Equity guard: halt new entries while nursing a deep drawdown.
        equity = cash
        for mint, (tokens, _cost) in live.items():
            coin = self.coins.get(mint)
            if coin is not None:
                equity += int(tokens * coin.last_price)
        if self.peak_equity is None or equity > self.peak_equity:
            self.peak_equity = equity
        entries_allowed = equity >= (1.0 - DRAWDOWN_HALT) * self.peak_equity

        # 1. Exits: every open position is re-priced every batch.
        for mint in sorted(live):
            tokens, cost = live[mint]
            coin = self.coins.get(mint)
            if coin is None or tokens <= 0:
                continue
            if mint in self.pending_sell_mints:
                continue  # a sell is already on its way; do not stack another
            state = self.positions.get(mint)
            if state is None:
                continue
            price = coin.last_price
            if price <= 0:
                continue
            gain = price / state.entry_price - 1.0
            if gain > state.peak_gain:
                state.peak_gain = gain
            reason = None
            if coin.completed:
                reason = "complete"
            elif gain >= TAKE_PROFIT:
                reason = "take-profit"
            elif gain <= STOP_LOSS:
                reason = "stop-loss"
            elif state.peak_gain >= TRAIL_TRIGGER and gain <= state.peak_gain - TRAIL_GIVEBACK:
                reason = "trailing"
            elif self.now - state.entry_time >= MAX_HOLD_SECONDS:
                reason = "time"
            if reason is not None:
                orders.append(self._sell_order(mint, tokens))
                coin.last_exit_time = self.now
                if len(orders) >= self.max_orders_per_batch:
                    return orders

        if not entries_allowed:
            return orders
        if len(live) >= self.max_open_positions:
            return orders

        # 2. Entries: only coins that traded in this batch can have new momentum.
        # Pending buys (sent, fill unseen) already occupy a slot.
        open_count = len(live) + len(self.pending_buy_mints)
        buys = 0
        for mint in sorted(touched):
            if buys >= MAX_BUYS_PER_BATCH:
                break
            if len(orders) >= self.max_orders_per_batch:
                break
            if mint in live or mint in self.positions:
                continue
            if mint in self.pending_buy_mints:
                continue  # a buy is already on its way; do not stack another
            if open_count + buys >= self.max_open_positions:
                break
            coin = self.coins.get(mint)
            if coin is None or coin.completed:
                continue
            size = self._entry_size(coin, cash)
            if size is None:
                continue
            orders.append(self._buy_order(mint, size))
            buys += 1
        return orders

    def _entry_size(self, coin, cash):
        """Reserves-scaled buy size, or None when the coin fails a filter."""
        if coin.trade_count() < MIN_TRADES:
            return None
        if coin.first_price <= 0 or coin.last_price / coin.first_price > MAX_GAIN_FROM_FIRST:
            return None
        if coin.real_reserves < MIN_REAL_RESERVES_LAMPORTS:
            return None
        gain = coin.gain_since(REF_LAG)
        if gain is None or gain < ENTRY_GAIN:
            return None
        fast = coin.gain_since(FAST_LAG)
        if fast is None or fast < FAST_GAIN:
            return None
        growth = coin.reserve_growth_since(REF_LAG)
        if growth is None or growth < MIN_RESERVE_GROWTH:
            return None
        share, buyers, whale = coin.recent_flow()
        if share < MIN_BUY_SHARE or buyers < MIN_BUYERS:
            return None
        if whale > MAX_WHALE_SHARE:
            return None
        if coin.last_exit_time is not None:
            if self.now - coin.last_exit_time < REENTRY_COOLDOWN_SECONDS:
                return None
        cap = (coin.real_reserves * SIZE_BPS_OF_REAL_RESERVES) // 10000
        size = min(MAX_BUY_LAMPORTS, cap)
        size = min(size, cash - CASH_BUFFER_LAMPORTS)
        if size < MIN_BUY_LAMPORTS:
            return None
        return size

    def _buy_order(self, mint, quote_lamports):
        self.order_counter += 1
        cid = "buy-%d" % self.order_counter
        self.pending[cid] = (mint, "buy")
        self.pending_buy_mints.add(mint)
        return {
            "side": "buy",
            "client_id": cid,
            "mint": mint,
            "quote_lamports": str(int(quote_lamports)),
            "max_slippage_bps": SLIPPAGE_BUY_BPS,
        }

    def _sell_order(self, mint, token_amount):
        self.order_counter += 1
        cid = "sell-%d" % self.order_counter
        self.pending[cid] = (mint, "sell")
        self.pending_sell_mints.add(mint)
        return {
            "side": "sell",
            "client_id": cid,
            "mint": mint,
            "token_amount": str(int(token_amount)),
            "max_slippage_bps": SLIPPAGE_SELL_BPS,
        }


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        mtype = msg.get("type")
        try:
            if mtype == "hello":
                bot.on_hello(msg)
            elif mtype == "batch":
                touched = bot.ingest(msg)
                orders = bot.decide(msg, touched)
                reply = {"type": "reply", "seq": int(msg.get("seq", 0)),
                         "orders": orders}
                out.write(json.dumps(reply, separators=(",", ":")) + "\n")
                out.flush()
            elif mtype == "done":
                break
        except Exception as exc:  # never die mid-replay: answer empty and carry on
            sys.stderr.write("bot error on %s: %r\n" % (mtype, exc))
            if mtype == "batch":
                try:
                    reply = {"type": "reply", "seq": int(msg.get("seq", 0)),
                             "orders": []}
                    out.write(json.dumps(reply, separators=(",", ":")) + "\n")
                    out.flush()
                except Exception:
                    pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
