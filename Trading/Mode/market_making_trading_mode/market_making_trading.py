# pylint: disable=E701
# Drakkar-Software OctoBot-Tentacles
#  Copyright (c) Drakkar-Software, All rights reserved.
#
#  This library is free software; you can redistribute it and/or
#  modify it under the terms of the GNU Lesser General Public
#  License as published by the Free Software Foundation; either
#  version 3.0 of the License, or (at your option) any later version.
#
#  This library is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
#  Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public
#  License along with this library.
import asyncio
import collections
import dataclasses
import decimal
import typing

import octobot_commons.enums as commons_enums
import octobot_commons.constants as common_constants
import octobot_commons.databases as commons_databases
import octobot_commons.symbols.symbol_util as symbol_util
import octobot_commons.pretty_printer
import octobot_tentacles_manager.api
import octobot_trading.api as trading_api
import octobot_trading.constants as trading_constants
import octobot_trading.exchange_channel as exchanges_channel
import octobot_trading.enums as trading_enums
import octobot_trading.errors as trading_errors
import octobot_trading.modes as trading_modes
import octobot_trading.personal_data as trading_personal_data
import octobot_trading.exchanges as trading_exchanges
import tentacles.Trading.Mode.market_making_trading_mode.order_book_distribution as order_book_distribution
import tentacles.Trading.Mode.market_making_trading_mode.reference_price as reference_price_import
import tentacles.Automation.trigger_events.volatility_threshold_event.volatility_threshold as volatility_threshold


@dataclasses.dataclass
class OrderData:
    side: trading_enums.TradeOrderSide = None
    quantity: decimal.Decimal = trading_constants.ZERO
    price: decimal.Decimal = trading_constants.ZERO
    symbol: str = 0


class OrderAction:
    pass


@dataclasses.dataclass
class CreateOrderAction(OrderAction):
    order_data: OrderData

    @classmethod
    def from_book_order_data(cls, symbol, order: order_book_distribution.BookOrderData):
        return cls(
            OrderData(
                side=order.side,
                quantity=order.amount,
                price=order.price,
                symbol=symbol,
            )
        )


@dataclasses.dataclass
class CancelOrderAction(OrderAction):
    order: trading_personal_data.Order


@dataclasses.dataclass
class OrdersUpdatePlan:
    order_actions: list[OrderAction] = dataclasses.field(default_factory=list)
    cancelled: bool = False
    cancellable: bool = True
    force_cancelled: bool = False
    processed: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)
    trigger_source: str = ""

    def __str__(self):
        cancel_actions = [a for a in self.order_actions if isinstance(a, CancelOrderAction)]
        create_actions = [a for a in self.order_actions if isinstance(a, CreateOrderAction)]
        return (
            f"{self.__class__.__name__} of {len(self.order_actions)} {OrderAction.__name__} [{len(cancel_actions)} "
            f"{CancelOrderAction.__name__} & {len(create_actions)} {CreateOrderAction.__name__}], "
            f"cancelled: {self.cancelled} cancellable: {self.cancellable} "
            f"[trigger_source: {self.trigger_source}]"
        )


class SkippedAction(Exception):
    pass


@dataclasses.dataclass
class _FillRateBucket:
    minute_ts: int
    filled_quote_value: decimal.Decimal


class SideFillRateTracker:
    """
    Rolling per-minute-bucket tracker of filled quote-value on one order side, used by the fill-rate
    circuit breaker to detect an abnormal one-sided fill burst (a sweep). Mirrors the bucketing
    approach of volatility_threshold.VolatilityThresholdChecker.
    """

    def __init__(self, window_in_minutes: float):
        self.window_in_minutes: float = window_in_minutes
        self._buckets: list[_FillRateBucket] = []

    def on_fill(self, quote_value: decimal.Decimal, current_time: float) -> None:
        minute_ts = int(current_time - (current_time % common_constants.MINUTE_TO_SECONDS))
        if self._buckets and self._buckets[-1].minute_ts == minute_ts:
            self._buckets[-1].filled_quote_value += quote_value
        else:
            self._buckets.append(_FillRateBucket(minute_ts, quote_value))
        # +1 to keep the current minute's bucket within the window as well
        oldest_allowed_minute_ts = minute_ts - int(self.window_in_minutes)
        self._buckets = [b for b in self._buckets if b.minute_ts >= oldest_allowed_minute_ts]

    def get_filled_quote_value_in_window(self, current_time: float) -> decimal.Decimal:
        minute_ts = int(current_time - (current_time % common_constants.MINUTE_TO_SECONDS))
        oldest_allowed_minute_ts = minute_ts - int(self.window_in_minutes)
        return sum(
            (b.filled_quote_value for b in self._buckets if b.minute_ts >= oldest_allowed_minute_ts),
            trading_constants.ZERO
        )


@dataclasses.dataclass
class _ReferencePriceSample:
    timestamp: float
    price: decimal.Decimal


class ReferencePriceSmoother:
    """
    Rolling-window median of the raw reference price. A pump-and-dump sweep produces a burst of
    extreme prints that a single-tick reference price would immediately chase (quoting right into the
    spike); the median of the window is outvoted by the surrounding, unmanipulated samples instead, so
    quoting lags behind a brief spike/dump rather than reacting to it directly.
    """

    def __init__(self, window_seconds: float):
        self.window_seconds: float = window_seconds
        self._samples: list[_ReferencePriceSample] = []

    def on_new_price(self, price: decimal.Decimal, current_time: float) -> decimal.Decimal:
        self._samples.append(_ReferencePriceSample(current_time, price))
        oldest_allowed = current_time - self.window_seconds
        self._samples = [s for s in self._samples if s.timestamp >= oldest_allowed]
        sorted_prices = sorted(s.price for s in self._samples)
        mid = len(sorted_prices) // 2
        if len(sorted_prices) % 2:
            return sorted_prices[mid]
        return (sorted_prices[mid - 1] + sorted_prices[mid]) / decimal.Decimal("2")


class MarketMakingTradingMode(trading_modes.AbstractTradingMode):
    REQUIRE_TRADES_HISTORY = False   # set True when this trading mode needs the trade history to operate
    SUPPORTS_INITIAL_PORTFOLIO_OPTIMIZATION = False  # set True when self._optimize_initial_portfolio is implemented
    SUPPORTS_HEALTH_CHECK = False   # set True when self.health_check is implemented

    MIN_SPREAD = "min_spread"
    MAX_SPREAD = "max_spread"
    BIDS_COUNT = "bids_count"
    ASKS_COUNT = "asks_count"
    REFERENCE_EXCHANGE = "reference_exchange"
    MIN_REFRESH_INTERVAL = "min_refresh_interval_seconds"
    ORDER_QUOTE_AMOUNT = "order_quote_amount"
    TOTAL_LIQUIDITY_QUOTE_AMOUNT = "total_liquidity_quote_amount"
    BOOK_SHAPE = "book_shape"
    MAX_BASE_BUDGET = "max_base_budget"
    MAX_QUOTE_BUDGET = "max_quote_budget"
    MAX_VOLATILITY_PERCENT = "max_volatility_percent"
    VOLATILITY_PERIOD_MINUTES = "volatility_period_minutes"
    VOLATILITY_SPREAD_MULTIPLIER = "volatility_spread_multiplier"
    TARGET_BASE_RATIO = "target_base_ratio"
    MAX_INVENTORY_SKEW_PERCENT = "max_inventory_skew_percent"
    FILL_RATE_WINDOW_MINUTES = "fill_rate_window_minutes"
    MAX_FILL_RATE_MULTIPLIER = "max_fill_rate_multiplier"
    FILL_RATE_COOLDOWN_MINUTES = "fill_rate_cooldown_minutes"
    REFERENCE_PRICE_SMOOTHING_WINDOW_SECONDS = "reference_price_smoothing_window_seconds"
    ROUND_TRIP_GUARD_SECONDS = "round_trip_guard_seconds"
    MAX_PORTFOLIO_DRAWDOWN_PERCENT = "max_portfolio_drawdown_percent"
    DRAWDOWN_CONFIRMATION_SECONDS = "drawdown_confirmation_seconds"
    LOCAL_EXCHANGE_PRICE = "local"

    MIN_SPREAD_DESC = "Min spread %: Percentage of the current price to use as bid-ask spread."
    MAX_SPREAD_DESC = "Max spread %: Percentage of the current price to use to define the target order book depth."
    BIDS_COUNT_DECS = "Bids count: How many buy orders to create in the order book."
    ASKS_COUNT_DECS = "Asks count: How many sell orders to create in the order book."
    REFERENCE_EXCHANGE_DESC = (
        f"Reference exchange. Used as the price source to create the order book's orders from. "
        f"This exchange need to have a trading market for the selected traded pair. Example: \"binance\". "
        f"Use \"{LOCAL_EXCHANGE_PRICE}\" to use the current exchange price."
    )
    MIN_REFRESH_INTERVAL_DESC = (
        "Min refresh interval (seconds): Minimum time between order book refreshes triggered by price changes. "
        "Set to 0 to refresh on every price update. Order fills always trigger an immediate refresh regardless."
    )
    ORDER_QUOTE_AMOUNT_DESC = (
        "Order quote amount: Fixed size of each order in quote currency (e.g. 500 = 500 USDT per order). "
        "When set, all orders on both sides will be exactly this size. If a total liquidity amount is also set, "
        "it caps how many orders can be created per side (fewer, full-size orders rather than smaller ones) so "
        "the side's total never exceeds it. Set to 0 to use total liquidity amount or daily_volume_percent instead."
    )
    TOTAL_LIQUIDITY_QUOTE_AMOUNT_DESC = (
        "Total liquidity amount: Total size, in quote currency, of all bid orders combined (mirrored on the ask "
        "side at the reference price). Spread across orders according to the book shape. When order quote amount "
        "is also set, this instead caps the number of fixed-size orders created per side. "
        "Set to 0 to use daily_volume_percent instead."
    )
    BOOK_SHAPE_DESC = (
        f"Book shape: how order sizes are distributed across the book. \"{order_book_distribution.DECREASING}\": "
        f"smaller orders closer to the current price. \"{order_book_distribution.INCREASING}\": larger orders "
        f"closer to the current price. \"{order_book_distribution.RANDOM}\": randomized order sizes."
    )
    MAX_BASE_BUDGET_DESC = (
        "Max base budget: Maximum amount of base currency this strategy is allowed to use. "
        "Protects the rest of the portfolio. Set to 0 for no limit."
    )
    MAX_QUOTE_BUDGET_DESC = (
        "Max quote budget: Maximum amount of quote currency this strategy is allowed to use. "
        "Protects the rest of the portfolio. Set to 0 for no limit."
    )
    MAX_VOLATILITY_PERCENT_DESC = (
        "Max volatility %: When the reference price moves further than this percentage from its recent average "
        "within the volatility period, temporarily widen the spread to reduce adverse-selection risk. "
        "Set to 0 to disable."
    )
    VOLATILITY_PERIOD_MINUTES_DESC = (
        "Volatility period (minutes): rolling window used to compute the recent average price for the "
        "volatility guard."
    )
    VOLATILITY_SPREAD_MULTIPLIER_DESC = (
        "Volatility spread multiplier: factor applied to min/max spread while the volatility guard is triggered."
    )
    TARGET_BASE_RATIO_DESC = (
        "Target base ratio: target fraction (0-1) of portfolio value (in quote terms) to hold as base "
        "currency. When holdings drift from this ratio, the side that would worsen the imbalance "
        "(buying when already base-heavy, selling when already quote-heavy) gets scaled down."
    )
    MAX_INVENTORY_SKEW_PERCENT_DESC = (
        "Max inventory skew %: how much to shrink the over-exposed side's order volumes when holdings "
        "are at their furthest allowed deviation from the target base ratio. Set to 0 to disable "
        "inventory-based skewing."
    )
    FILL_RATE_WINDOW_MINUTES_DESC = (
        "Fill rate window (minutes): rolling window used to sum how much quote value filled on each "
        "side, to detect an abnormal one-sided fill burst (a sweep)."
    )
    MAX_FILL_RATE_MULTIPLIER_DESC = (
        "Max fill rate multiplier: trigger the fill-rate circuit breaker when a side's filled quote "
        "value within the fill rate window exceeds this multiple of that side's configured target "
        "liquidity. Set to 0 to disable the circuit breaker."
    )
    FILL_RATE_COOLDOWN_MINUTES_DESC = (
        "Fill rate cooldown (minutes): once the fill-rate circuit breaker triggers on a side, how long "
        "that side stays paused (no new orders, existing orders on that side cancelled) before "
        "resuming normal quoting."
    )
    REFERENCE_PRICE_SMOOTHING_WINDOW_SECONDS_DESC = (
        "Reference price smoothing window (seconds): when set, the reference price used for quoting is "
        "the rolling median of raw prices observed over this window instead of the latest single tick. "
        "Smooths out a brief spike/dump (e.g. a pump-and-dump sweep) so the whole book doesn't chase a "
        "single manipulated print. Set to 0 to disable and use the latest tick directly."
    )
    ROUND_TRIP_GUARD_SECONDS_DESC = (
        "Round-trip guard (seconds): after a fill on one side, block any new order on the opposite side "
        "from pricing worse than that fill (adjusted by the min spread) for this many seconds. Defends "
        "against a fast buy-the-ask / nudge-the-price-up / sell-the-bid round trip that drains funds on "
        "every repetition regardless of how small each price step is, since speed (not size) is what "
        "makes it work. Set to 0 to disable."
    )
    MAX_PORTFOLIO_DRAWDOWN_PERCENT_DESC = (
        "Max portfolio drawdown %: last-resort kill switch. Tracks this strategy's managed portfolio "
        "value (in quote terms) against its rolling high-water mark; if it ever drops more than this "
        "percentage below that peak, immediately cancels every order and permanently stops quoting on "
        "both sides (does not auto-resume: requires a restart once the cause has been reviewed). Catches "
        "the outcome of a real, sustained loss regardless of the mechanism -- including ones the other "
        "protections weren't designed for. Set to 0 to disable."
    )
    DRAWDOWN_CONFIRMATION_SECONDS_DESC = (
        "Drawdown confirmation seconds: how long a portfolio drawdown breach must persist before the "
        "kill switch above actually triggers. A single instantaneous reading can be transiently wrong "
        "(eg. local funds/open orders bookkeeping momentarily out of sync with the exchange during "
        "order replace bursts, with no actual loss), so the breach must still be present after this "
        "many seconds of continued checking before it latches. Set to 0 to trigger on the first read."
    )

    def init_user_inputs(self, inputs: dict) -> None:
        """
        Called right before starting the tentacle, should define all the tentacle's user inputs unless
        those are defined somewhere else.
        """
        self.UI.user_input(
            self.MIN_SPREAD, commons_enums.UserInputTypes.FLOAT, 2, inputs,
            min_val=0, max_val=int(order_book_distribution.TARGET_CUMULATED_VOLUME_PERCENT * 2) ,
            other_schema_values={"exclusiveMinimum": True, "exclusiveMaximum": True}, title=self.MIN_SPREAD_DESC
        )
        self.UI.user_input(
            self.MAX_SPREAD, commons_enums.UserInputTypes.FLOAT, 6, inputs,
            min_val=0, max_val=200, other_schema_values={"exclusiveMinimum": True, "exclusiveMaximum": True},
            title=self.MAX_SPREAD_DESC,
        )
        self.UI.user_input(
            self.BIDS_COUNT, commons_enums.UserInputTypes.INT, 5, inputs,
            min_val=0, max_val=order_book_distribution.MAX_HANDLED_BIDS_ORDERS,
            other_schema_values={"exclusiveMinimum": True, "exclusiveMaximum": False}, title=self.BIDS_COUNT_DECS,
        )
        self.UI.user_input(
            self.ASKS_COUNT, commons_enums.UserInputTypes.INT, 5, inputs,
            min_val=0, max_val=order_book_distribution.MAX_HANDLED_ASKS_ORDERS,
            other_schema_values={"exclusiveMinimum": True, "exclusiveMaximum": False}, title=self.ASKS_COUNT_DECS,
        )
        self.UI.user_input(
            self.REFERENCE_EXCHANGE, commons_enums.UserInputTypes.TEXT,
            "binance", inputs,
            other_schema_values={"inputAttributes": {"placeholder": "binance"}},
            title=self.REFERENCE_EXCHANGE_DESC
        )
        self.UI.user_input(
            self.MIN_REFRESH_INTERVAL, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.MIN_REFRESH_INTERVAL_DESC,
        )
        self.UI.user_input(
            self.ORDER_QUOTE_AMOUNT, commons_enums.UserInputTypes.FLOAT, 100, inputs,
            min_val=0, title=self.ORDER_QUOTE_AMOUNT_DESC,
        )
        self.UI.user_input(
            self.TOTAL_LIQUIDITY_QUOTE_AMOUNT, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.TOTAL_LIQUIDITY_QUOTE_AMOUNT_DESC,
        )
        self.UI.user_input(
            self.BOOK_SHAPE, commons_enums.UserInputTypes.OPTIONS, order_book_distribution.DECREASING, inputs,
            options=[
                order_book_distribution.DECREASING, order_book_distribution.INCREASING, order_book_distribution.RANDOM
            ],
            title=self.BOOK_SHAPE_DESC,
        )
        self.UI.user_input(
            self.MAX_BASE_BUDGET, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.MAX_BASE_BUDGET_DESC,
        )
        self.UI.user_input(
            self.MAX_QUOTE_BUDGET, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.MAX_QUOTE_BUDGET_DESC,
        )
        self.UI.user_input(
            self.MAX_VOLATILITY_PERCENT, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.MAX_VOLATILITY_PERCENT_DESC,
        )
        self.UI.user_input(
            self.VOLATILITY_PERIOD_MINUTES, commons_enums.UserInputTypes.FLOAT, 60, inputs,
            min_val=1, title=self.VOLATILITY_PERIOD_MINUTES_DESC,
        )
        self.UI.user_input(
            self.VOLATILITY_SPREAD_MULTIPLIER, commons_enums.UserInputTypes.FLOAT, 2, inputs,
            min_val=1, title=self.VOLATILITY_SPREAD_MULTIPLIER_DESC,
        )
        self.UI.user_input(
            self.TARGET_BASE_RATIO, commons_enums.UserInputTypes.FLOAT, 0.5, inputs,
            min_val=0, max_val=1, title=self.TARGET_BASE_RATIO_DESC,
        )
        self.UI.user_input(
            # disabled (0) by default, same convention as MAX_VOLATILITY_PERCENT: this changes quoting
            # behavior and should be an explicit opt-in per pair, not silently active for every user of
            # this tentacle
            self.MAX_INVENTORY_SKEW_PERCENT, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, max_val=100, title=self.MAX_INVENTORY_SKEW_PERCENT_DESC,
        )
        self.UI.user_input(
            self.FILL_RATE_WINDOW_MINUTES, commons_enums.UserInputTypes.FLOAT, 5, inputs,
            min_val=1, title=self.FILL_RATE_WINDOW_MINUTES_DESC,
        )
        self.UI.user_input(
            # disabled (0) by default: see MAX_INVENTORY_SKEW_PERCENT above
            self.MAX_FILL_RATE_MULTIPLIER, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.MAX_FILL_RATE_MULTIPLIER_DESC,
        )
        self.UI.user_input(
            self.FILL_RATE_COOLDOWN_MINUTES, commons_enums.UserInputTypes.FLOAT, 15, inputs,
            min_val=0, title=self.FILL_RATE_COOLDOWN_MINUTES_DESC,
        )
        self.UI.user_input(
            # disabled (0) by default: see MAX_INVENTORY_SKEW_PERCENT above
            self.REFERENCE_PRICE_SMOOTHING_WINDOW_SECONDS, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.REFERENCE_PRICE_SMOOTHING_WINDOW_SECONDS_DESC,
        )
        self.UI.user_input(
            # disabled (0) by default: see MAX_INVENTORY_SKEW_PERCENT above
            self.ROUND_TRIP_GUARD_SECONDS, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, title=self.ROUND_TRIP_GUARD_SECONDS_DESC,
        )
        self.UI.user_input(
            self.DRAWDOWN_CONFIRMATION_SECONDS, commons_enums.UserInputTypes.FLOAT, 60, inputs,
            min_val=0, title=self.DRAWDOWN_CONFIRMATION_SECONDS_DESC,
        )
        self.UI.user_input(
            # disabled (0) by default: see MAX_INVENTORY_SKEW_PERCENT above
            self.MAX_PORTFOLIO_DRAWDOWN_PERCENT, commons_enums.UserInputTypes.FLOAT, 0, inputs,
            min_val=0, max_val=100, title=self.MAX_PORTFOLIO_DRAWDOWN_PERCENT_DESC,
        )

    def get_current_state(self) -> (str, float):
        order = self.producers[0].get_market_making_orders() if self.producers else []
        bids = [o for o in order if o.side == trading_enums.TradeOrderSide.SELL]
        asks = [o for o in order if o.side == trading_enums.TradeOrderSide.BUY]
        if len(bids) > len(asks):
            state = trading_enums.EvaluatorStates.LONG
        elif len(bids) < len(asks):
            state = trading_enums.EvaluatorStates.SHORT
        else:
            state = trading_enums.EvaluatorStates.NEUTRAL
        bid_volume = sum(o.total_cost for o in bids)
        ask_volume = sum(o.origin_quantity for o in asks)
        symbol = symbol_util.parse_symbol(self.symbol)
        return (
            state.name,
            f"{bid_volume} {symbol.quote} in {len(bids)} bids, {ask_volume} {symbol.base} in {len(asks)} asks"
        )

    def get_mode_producer_classes(self) -> list:
        return [MarketMakingTradingModeProducer]

    def get_mode_consumer_classes(self) -> list:
        return [MarketMakingTradingModeConsumer]

    @classmethod
    def get_is_trading_on_exchange(cls, exchange_name, tentacles_setup_config) -> bool:
        """
        returns True if exchange_name is trading exchange or the hedging exchange
        """
        return cls.has_trading_exchange_configuration(
            exchange_name, octobot_tentacles_manager.api.get_tentacle_config(tentacles_setup_config, cls)
        )

    @classmethod
    def get_is_using_trading_mode_on_exchange(cls, exchange_name, tentacles_setup_config) -> bool:
        """
        returns True if exchange_name is a trading exchange that is not the hedging exchange
        """
        return cls.has_trading_exchange_configuration(
            exchange_name, octobot_tentacles_manager.api.get_tentacle_config(tentacles_setup_config, cls)
        )

    @classmethod
    def has_trading_exchange_configuration(cls, exchange_name, tentacle_config: dict):
        pairs_settings_for_exchange = cls.get_pair_settings_for_exchange(exchange_name, tentacle_config)
        # trade on this exchange if there is at least a pair config for this exchange
        return bool(pairs_settings_for_exchange)

    @classmethod
    def get_pair_settings_for_exchange(cls, target_exchange_name, tentacle_config) -> list:
        if cls.is_exchange_compatible_pair_setting(tentacle_config, target_exchange_name):
            return [tentacle_config]
        return []

    def get_pair_settings(self) -> list:
        if self.is_exchange_compatible_pair_setting(self.trading_config, self.exchange_manager.exchange_name):
            return [self.trading_config]
        return []

    @classmethod
    def is_exchange_compatible_pair_setting(cls, trading_config: dict, target_exchange_name: str) -> bool:
        return (
            trading_config[cls.REFERENCE_EXCHANGE] != target_exchange_name
        )

    @classmethod
    def get_is_symbol_wildcard(cls) -> bool:
        return False

    @staticmethod
    def is_backtestable():
        return False

    @classmethod
    def is_ignoring_cancelled_orders_trades(cls) -> bool:
        return True

    async def create_consumers(self) -> list:
        consumers = await super().create_consumers()
        # order consumer: filter by symbol not be triggered only on this symbol's orders
        order_consumer = await exchanges_channel.get_chan(trading_personal_data.OrdersChannel.get_name(),
                                                          self.exchange_manager.id).new_consumer(
            self._order_notification_callback,
            symbol=self.symbol
        )
        # trade consumer: PnL entry/exit tagging happens here, once a sell trade is actually recorded
        # (not at order creation time), so it can match against whatever FIFO entries exist by then
        trade_consumer = await exchanges_channel.get_chan(trading_personal_data.TradesChannel.get_name(),
                                                          self.exchange_manager.id).new_consumer(
            self._trade_notification_callback,
            symbol=self.symbol
        )
        return consumers + [order_consumer, trade_consumer]

    async def _order_notification_callback(
        self, exchange, exchange_id, cryptocurrency, symbol, order, update_type, is_from_bot
    ):
        if order[trading_enums.ExchangeConstantsOrderColumns.TYPE.value] != trading_enums.TradeOrderType.LIMIT.value:
            return
        status = order[trading_enums.ExchangeConstantsOrderColumns.STATUS.value]
        if status == trading_enums.OrderStatus.FILLED.value:
            await self.producers[0].order_filled_callback(order)
        elif status == trading_enums.OrderStatus.CANCELED.value:
            # is_from_bot only reflects whether this bot created the order, not who requested this
            # cancel: our own rebalance-driven cancels are tracked explicitly in own_cancelled_order_ids
            # since they're already followed by a replacement order in the same action plan
            order_id = order[trading_enums.ExchangeConstantsOrderColumns.ID.value]
            # this order never filled: forget it as a future PnL-matching candidate (no-op if untracked)
            if self.producers[0].forget_own_order(order_id):
                await self.producers[0].save_pnl_matching_state()
            own_cancelled_ids = self.producers[0].own_cancelled_order_ids
            if order_id in own_cancelled_ids:
                own_cancelled_ids.discard(order_id)
            else:
                await self.producers[0].order_cancelled_callback(order)

    async def _trade_notification_callback(
        self, exchange, exchange_id, cryptocurrency, symbol, trade, old_trade
    ):
        if old_trade:
            # only tag newly-recorded trades: trades loaded from exchange history at startup have
            # no FIFO state to match against and aren't new PnL events
            return
        if trade[trading_enums.ExchangeConstantsOrderColumns.TYPE.value] != trading_enums.TradeOrderType.LIMIT.value:
            return
        if trade[trading_enums.ExchangeConstantsOrderColumns.SIDE.value] != trading_enums.TradeOrderSide.SELL.value:
            return
        self.producers[0].tag_sell_trade_with_fifo_entry(trade)
        await self.producers[0].save_pnl_matching_state()

    def set_default_config(self):
        raise RuntimeError(f"Impossible to start {self.get_name()} without a valid configuration file.")

    @classmethod
    def get_order_book_distribution(
        cls, pair_config: dict, spread_multiplier: decimal.Decimal = trading_constants.ONE,
        bid_volume_scale: decimal.Decimal = trading_constants.ONE,
        ask_volume_scale: decimal.Decimal = trading_constants.ONE,
        bids_count_override: typing.Optional[int] = None,
        asks_count_override: typing.Optional[int] = None,
    ) -> order_book_distribution.OrderBookDistribution:
        try:
            min_spread = decimal.Decimal(str(pair_config[cls.MIN_SPREAD] / 100)) * spread_multiplier
            max_spread = decimal.Decimal(str(pair_config[cls.MAX_SPREAD] / 100)) * spread_multiplier
            if spread_multiplier > trading_constants.ONE:
                # keep min_spread within the range allowed by validate_config() even when widened
                allowed_min_spread = (
                    decimal.Decimal("2") * order_book_distribution.TARGET_CUMULATED_VOLUME_PERCENT
                    / trading_constants.ONE_HUNDRED
                )
                min_spread = min(min_spread, allowed_min_spread)
            # bids_count_override / asks_count_override: used by the fill-rate circuit breaker to pause
            # (count=0) a side that just absorbed an abnormal one-sided fill burst
            bids_count = int(pair_config[cls.BIDS_COUNT]) if bids_count_override is None else bids_count_override
            asks_count = int(pair_config[cls.ASKS_COUNT]) if asks_count_override is None else asks_count_override
            raw_quote_amount = pair_config.get(cls.ORDER_QUOTE_AMOUNT, 100)
            order_quote_amount = decimal.Decimal(str(raw_quote_amount)) if raw_quote_amount else None
            raw_total_liquidity_amount = pair_config.get(cls.TOTAL_LIQUIDITY_QUOTE_AMOUNT, 0)
            total_liquidity_quote_amount = (
                decimal.Decimal(str(raw_total_liquidity_amount)) if raw_total_liquidity_amount else None
            )
            direction = pair_config.get(cls.BOOK_SHAPE, order_book_distribution.DECREASING)
            return order_book_distribution.OrderBookDistribution(
                bids_count, asks_count, min_spread, max_spread,
                order_quote_amount=order_quote_amount,
                total_liquidity_quote_amount=total_liquidity_quote_amount,
                direction=direction,
                bid_volume_scale=bid_volume_scale,
                ask_volume_scale=ask_volume_scale,
            )
        except TypeError as err:
            raise ValueError(f"Invalid config value: {err}") from err


class MarketMakingTradingModeConsumer(trading_modes.AbstractTradingModeConsumer):
    ORDER_ACTIONS_PLAN_KEY = "order_actions_plan"
    CURRENT_PRICE_KEY = "current_price"
    SYMBOL_MARKET_KEY = "symbol_market"

    def skip_portfolio_available_check_before_creating_orders(self) -> bool:
        """
        When returning true, will skip portfolio available funds check
        before calling self.create_new_orders().
        Override if necessary
        """
        # will cancel orders and free funds if necessary
        return True

    async def create_new_orders(self, symbol, final_note, state, **kwargs):
        # use dict default getter: can't afford missing data
        data = kwargs[self.CREATE_ORDER_DATA_PARAM]
        order_actions_plan: OrdersUpdatePlan = data[self.ORDER_ACTIONS_PLAN_KEY]
        current_price = data[self.CURRENT_PRICE_KEY]
        symbol_market = data[self.SYMBOL_MARKET_KEY]
        try:
            if self.trading_mode.producers[0].should_stop:
                self.logger.info(
                    f"Skipping creating new orders for {symbol} {self.exchange_manager.exchange_name}: "
                    f"bot should stop"
                )
                return []
            if order_actions_plan.cancelled:
                # any plan can be cancelled if it did not start processing
                self.logger.info(f"Cancelling {str(order_actions_plan)} action plan processing: plan did not start")
                return []
            else:
                self.logger.info(f"Starting {str(order_actions_plan)} action plan processing")
                return await self._process_plan(order_actions_plan, current_price, symbol_market)
        finally:
            order_actions_plan.processed.set()

    async def _process_plan(
        self,
        order_actions_plan: OrdersUpdatePlan,
        current_price: decimal.Decimal,
        symbol_market: dict
    ):
        created_orders = []
        cancelled_orders = []
        processed_actions = {}
        skipped_actions = {}
        scheduled_actions = collections.deque(order_actions_plan.order_actions)

        while scheduled_actions:
            action = scheduled_actions.popleft()
            try:
                if (
                    (order_actions_plan.cancelled and order_actions_plan.cancellable) or order_actions_plan.force_cancelled
                ):
                    actions_class = action.__class__.__name__
                    self.logger.debug(
                        f"{self.trading_mode.symbol} {self.exchange_manager.exchange_name} "
                        f"order actions cancelled, skipping {actions_class} action."
                    )
                    if actions_class not in skipped_actions:
                        skipped_actions[actions_class] = 1
                    else:
                        skipped_actions[actions_class] += 1
                else:
                    await self._process_action(
                        action, current_price, symbol_market,
                        processed_actions, created_orders, cancelled_orders
                    )
            except Exception as err:
                self.logger.exception(err, True, f"Error when processing {action}: {err}")

        self._log_actions_report(
            order_actions_plan, processed_actions, skipped_actions, created_orders, cancelled_orders
        )
        return created_orders

    def _log_actions_report(
        self, order_actions_plan, processed_actions, skipped_actions, created_orders, cancelled_orders
    ):
        skipped_actions_str = f", skipped actions: {skipped_actions}" if skipped_actions else ''
        create_actions = processed_actions.get(CreateOrderAction.__name__, 0)
        cancel_actions = processed_actions.get(CancelOrderAction.__name__, 0)
        self.logger.info(
            f"Completed {self.trading_mode.symbol} [{self.exchange_manager.exchange_name}] "
            f"{cancel_actions + create_actions}/{len(order_actions_plan.order_actions)} "
            f"order actions: {len(created_orders)}/{create_actions} created orders, "
            f"{len(cancelled_orders)}/{cancel_actions} cancelled orders{skipped_actions_str}."
        )

    async def _process_action(
        self, action: OrderAction, current_price, symbol_market,
        processed_actions: dict, created_orders: list, cancelled_orders: list,
        **kwargs,
    ):
        actions_class = action.__class__.__name__
        if isinstance(action, CreateOrderAction):
            created_orders += (
                await self.create_order(action.order_data, current_price, symbol_market, **kwargs)
            )
        elif isinstance(action, CancelOrderAction):
            if action.order.is_open():
                own_cancelled_ids = self.trading_mode.producers[0].own_cancelled_order_ids
                own_cancelled_ids.add(action.order.order_id)
                try:
                    await self.trading_mode.cancel_order(action.order)
                    cancelled_orders.append(action.order.order_id)
                    self.trading_mode.producers[0]._record_cancel_for_self_cross_guard(
                        action.order.side, action.order.origin_price
                    )
                except trading_errors.UnexpectedExchangeSideOrderStateError as err:
                    own_cancelled_ids.discard(action.order.order_id)
                    self.logger.warning(f"Skipped order cancel: {err}, order: {str(action.order)}")
                except trading_errors.OrderCancelError as err:
                    own_cancelled_ids.discard(action.order.order_id)
                    self.logger.warning(
                        f"Error when cancelling order, considering order as closed. Error: {err}, "
                        f"order: {str(action.order)}"
                    )
            else:
                self.logger.info(
                    f"{self.trading_mode.symbol} {self.exchange_manager.exchange_name} ignored cancel order "
                    f"action: Order is not open anymore. Order: {str(action.order)}"
                )
        else:
            raise NotImplementedError(
                f"{self.trading_mode.symbol} {self.exchange_manager.exchange_name} {action} is not supported"
            )
        # exchange-reported balance totals aren't atomic across order replace churn (see
        # _check_portfolio_drawdown_breaker): stamp every create/cancel so that check can wait out a
        # quiet window afterward instead of reading a mid-churn snapshot
        self.trading_mode.producers[0]._last_order_action_at = (
            self.exchange_manager.exchange.get_exchange_current_time()
        )
        if actions_class not in processed_actions:
            processed_actions[actions_class] = 1
        else:
            processed_actions[actions_class] += 1

    async def create_order(self, order_data, current_price, symbol_market, **kwargs):
        created_order = None
        currency, market = symbol_util.parse_symbol(order_data.symbol).base_and_quote()
        try:
            base_available = trading_api.get_portfolio_currency(self.exchange_manager, currency).available
            quote_available = trading_api.get_portfolio_currency(self.exchange_manager, market).available
            selling = order_data.side == trading_enums.TradeOrderSide.SELL
            quantity = trading_personal_data.decimal_adapt_order_quantity_because_fees(
                self.exchange_manager, order_data.symbol,
                trading_enums.TraderOrderType.SELL_LIMIT if selling else trading_enums.TraderOrderType.BUY_LIMIT,
                order_data.quantity, order_data.price, order_data.side,
            )
            orders_quantity_and_price = trading_personal_data.decimal_check_and_adapt_order_details_if_necessary(
                quantity,
                order_data.price,
                symbol_market
            )
            if orders_quantity_and_price:
                if len(orders_quantity_and_price) > 1:
                    self.logger.error(
                        f"Orders to create are too large and have to be split. This is not supported. "
                        f"Only creating the 1s order."
                    )
                    orders_quantity_and_price = orders_quantity_and_price[:1]
                for order_quantity, order_price in orders_quantity_and_price:
                    order_desc = (
                        f"{order_data.symbol} {order_data.side.value} [{self.exchange_manager.exchange_name}] order "
                        f"creation of {order_quantity} at {float(order_price)}"
                    )
                    should_skip, skip_message = self._should_skip(
                        selling, base_available, quote_available, order_quantity, order_price, order_desc, currency,
                        market, order_data.symbol, **kwargs
                    )
                    if should_skip:
                        self.logger.warning(f"Skipping {skip_message}")
                        return []
                    order_type = trading_enums.TraderOrderType.SELL_LIMIT if selling \
                        else trading_enums.TraderOrderType.BUY_LIMIT
                    current_order = trading_personal_data.create_order_instance(
                        trader=self.exchange_manager.trader,
                        order_type=order_type,
                        symbol=order_data.symbol,
                        current_price=current_price,
                        quantity=order_quantity,
                        price=order_price,
                    )
                    # disable instant fill to avoid looping order fill in simulator
                    current_order.allow_instant_fill = False
                    producer = self.trading_mode.producers[0]
                    # tag with whatever FIFO entries are already available now: Order.associated_entry_ids
                    # is copied onto its Trade at trade-creation time (before that Trade is persisted), so
                    # tagging here (rather than only post-hoc once the trade is recorded) survives a bot
                    # restart. Any buys that fill later (e.g. DCA'd into) are topped up at trade time by
                    # tag_sell_trade_with_fifo_entry instead, since they can't be known yet here.
                    entry_allocations = (
                        producer.allocate_entry_ids_for_sell(order_quantity) if selling else []
                    )
                    for entry_order_id, _ in entry_allocations:
                        current_order.associate_to_entry(entry_order_id)
                    created_order = await self.trading_mode.create_order(current_order)
                    if created_order:
                        # remember this order was created by this bot, so its eventual fill/trade can be
                        # tracked for PnL matching (see register_buy_fill_for_pnl_matching /
                        # tag_sell_trade_with_fifo_entry).
                        if selling:
                            producer.register_own_sell_order(current_order.order_id)
                            producer.record_sell_creation_allocation(current_order.order_id, entry_allocations)
                        else:
                            producer.register_own_buy_order(current_order.order_id)
                        await producer.save_pnl_matching_state()
                    elif entry_allocations:
                        # order was never actually created: give the tentatively allocated FIFO entries back
                        producer.return_unmatched_buy_entries(entry_allocations)
            if not created_order:
                self.logger.warning(
                    f"No order created for {order_data} (quantity: {quantity}): "
                    f"incompatible with exchange minimum rules. "
                    f"Limits: {symbol_market[trading_enums.ExchangeConstantsMarketStatusColumns.LIMITS.value]}"
                )
        except (SkippedAction, trading_errors.MissingFunds):
            raise
        except Exception as err:
            self.logger.error(f"Failed to create order : {err}. Order: {order_data}")
            return []
        return [] if created_order is None else [created_order]

    def _should_skip(
        self, selling, base_available, quote_available, order_quantity, order_price,
        order_desc, currency, market, symbol, **kwargs
    ):
        # confirmed live: this comparison alone isn't enough to guarantee the exchange will accept the
        # order -- some exchanges (eg. Safetrade) actually reserve quantity * (1 + fee_rate) of base for
        # a sell order, not just quantity, so an order sized to exactly 100% of "available" can pass this
        # check yet still be rejected as insufficient_balance / PortfolioNegativeValueError by the
        # exchange itself. This is the last choke point before any order (regardless of which upstream
        # sizing logic produced it) actually reaches the exchange, so apply the same safety margin here
        # as a final backstop, independent of whatever margin upstream sizing did or didn't apply.
        skip_message = ""
        if selling:
            if base_available * MarketMakingTradingModeProducer._AVAILABLE_FUNDS_SAFETY_MARGIN < order_quantity:
                skip_message = (
                    f"{order_desc}: "
                    f"not enough {currency}: available: {base_available}, required: {order_quantity}"
                )
        elif quote_available * MarketMakingTradingModeProducer._AVAILABLE_FUNDS_SAFETY_MARGIN < order_quantity * order_price:
            skip_message = (
                f"Skipping {order_desc}: not enough {market}: available: {quote_available}, "
                f"required: {order_quantity * order_price}"
            )
        if not skip_message:
            skip_message = self._get_self_cross_skip_message(selling, order_price, symbol, order_desc)
        return bool(skip_message), skip_message

    def _get_self_cross_skip_message(self, selling, order_price, symbol, order_desc) -> str:
        open_orders = self.exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
        opposite_side = trading_enums.TradeOrderSide.BUY if selling else trading_enums.TradeOrderSide.SELL
        opposite_prices = [o.origin_price for o in open_orders if o.side is opposite_side]
        opposite_prices += self.trading_mode.producers[0]._get_recently_cancelled_opposite_prices(opposite_side)
        if not opposite_prices:
            return ""
        if selling:
            best_opposite_bid = max(opposite_prices)
            if order_price <= best_opposite_bid:
                return f"{order_desc}: would cross own open or recently-cancelled buy order at {best_opposite_bid}"
        else:
            best_opposite_ask = min(opposite_prices)
            if order_price >= best_opposite_ask:
                return f"{order_desc}: would cross own open or recently-cancelled sell order at {best_opposite_ask}"
        return ""


class MarketMakingTradingModeProducer(trading_modes.AbstractTradingModeProducer):
    PRICE_FETCHING_TIMEOUT = 60
    ORDER_ACTION_TIMEOUT = 20
    INIT_RETRY_TIMER = 5
    REFERENCE_PRICE_INIT_DELAY = 60 # allow 60s before logging missing reference prices as error
    ORDERS_DESC = "market making"
    # grace period after a cancel before its price level is considered free again
    CANCEL_CONFIRMATION_GRACE_SECONDS = 2.0


    def __init__(self, channel, config, trading_mode, exchange_manager):
        super().__init__(channel, config, trading_mode, exchange_manager)
        # no state for this evaluator: always neutral
        self.state = trading_enums.EvaluatorStates.NEUTRAL

        # config
        self.symbol: str = trading_mode.symbol
        self.order_book_distribution: order_book_distribution.OrderBookDistribution = None
        self.reference_price = reference_price_import.PriceSource
        self.replace_whole_book_distance_threshold: float = 0.5
        self.min_refresh_interval_seconds: float = 0
        self._last_price_refresh_at: float = 0
        self.max_base_budget: decimal.Decimal = trading_constants.ZERO
        self.max_quote_budget: decimal.Decimal = trading_constants.ZERO
        self.volatility_checker: typing.Optional[volatility_threshold.VolatilityThresholdChecker] = None
        self.volatility_spread_multiplier: decimal.Decimal = trading_constants.ONE
        self._last_volatility_guard_log_at: float = 0

        # inventory skew: target fraction of portfolio value (quote terms) to hold as base currency,
        # and how much to shrink the over-exposed side's volumes at max deviation from that target
        self.target_base_ratio: decimal.Decimal = decimal.Decimal("0.5")
        self.max_inventory_skew_percent: decimal.Decimal = trading_constants.ZERO

        # guaranteed post-buy relist: base quantity from recent buy fills not yet reflected as an ask
        # in a created orders plan. Added to in order_filled_callback, drained in _apply_pending_relist.
        self._pending_relist_base_amount: decimal.Decimal = trading_constants.ZERO

        # fill-rate circuit breaker: detects an abnormal one-sided fill burst (a sweep) and pauses that
        # side (no new orders, existing ones on that side cancelled) for a cooldown period
        self.max_fill_rate_multiplier: decimal.Decimal = trading_constants.ZERO
        self.fill_rate_cooldown_seconds: float = 0
        self._buy_fill_rate_tracker: typing.Optional[SideFillRateTracker] = None
        self._sell_fill_rate_tracker: typing.Optional[SideFillRateTracker] = None
        # side -> exchange time (seconds) until which that side stays paused
        self._fill_rate_cooldown_until_by_side: dict[trading_enums.TradeOrderSide, float] = {}
        self._last_fill_rate_breaker_log_at: float = 0

        # reference price smoothing: replaces the latest raw tick with a rolling median so a brief
        # pump/dump spike doesn't immediately drag the whole book with it
        self._reference_price_smoother: typing.Optional[ReferencePriceSmoother] = None

        # round-trip guard: for a short cooldown after a fill, refuses to price a new order on the
        # opposite side worse than that fill, so a fast buy-the-ask/nudge-price/sell-the-bid round trip
        # can't repeatedly realize a loss no matter how quickly it's repeated
        self.round_trip_guard_seconds: float = 0
        self._last_fill_price_by_side: dict[trading_enums.TradeOrderSide, tuple] = {}

        # self-cross guard's cancel-confirmation grace period (see CANCEL_CONFIRMATION_GRACE_SECONDS
        # and _get_self_cross_skip_message): (price, cancelled_at) entries per side, pruned lazily
        self._recently_cancelled_by_side: dict[trading_enums.TradeOrderSide, list] = (
            collections.defaultdict(list)
        )

        # portfolio drawdown circuit breaker: last-resort kill switch. Tracks managed portfolio value
        # (quote terms) against its rolling high-water mark; once triggered it's a permanent latch for
        # this producer's lifetime (no cooldown/auto-resume), unlike every other protection above
        self.max_portfolio_drawdown_percent: decimal.Decimal = trading_constants.ZERO
        self.drawdown_confirmation_seconds: float = 60
        self._portfolio_value_high_water_mark: decimal.Decimal = trading_constants.ZERO
        self._drawdown_breaker_triggered: bool = False
        self._drawdown_breach_first_seen_at: typing.Optional[decimal.Decimal] = None
        # exchange-reported per-currency totals were observed to swing by real dollar amounts with zero
        # trades behind it while orders are actively being created/cancelled (order replace churn) --
        # the exchange's own balance snapshot isn't atomic across that churn, so give it a quiet window
        # after the last order action before trusting a reading for the drawdown check
        self._last_order_action_at: typing.Optional[decimal.Decimal] = None
        self.DRAWDOWN_ORDER_CHURN_QUIET_SECONDS: float = 15

        self.symbol_trading_config: dict = None
        self.healthy = False
        self.is_first_execution: bool = True
        self._started_at: float = 0
        self._last_error_at: float = 0
        self.latest_actions_plan: OrdersUpdatePlan = None
        self.last_target_buy_orders_count: int = 0
        self.last_target_sell_orders_count: int = 0
        self.subscribed_requirements_exchange_ids: set[str] = set()
        # order_ids this producer's own action plans just cancelled: lets _order_notification_callback
        # tell apart our own rebalance-driven cancels (already handled) from externally-triggered ones
        self.own_cancelled_order_ids: set[str] = set()

        # FIFO of unmatched buy fills not yet tagged onto a sell trade: [(buy_order_id, remaining_qty), ...].
        # Consumed once a sell TRADE is actually recorded (_trade_notification_callback /
        # tag_sell_trade_with_fifo_entry), not at sell order creation time: this way a sell always matches
        # against whatever buys have filled by the time it fills, including ones that fill after the sell
        # was created (e.g. DCA'd-into positions), matching how exchanges compute FIFO realized PnL from
        # the trade ledger rather than from order lifecycles. In-memory only: not persisted across restarts.
        self._unmatched_buy_entries: collections.deque = collections.deque()
        # buy_order_ids already pushed onto the FIFO above: the same FILLED notification for a given
        # order can be delivered more than once (harmless for the idempotent order-refresh trigger this
        # already causes, but would double-count the buy quantity here without this guard)
        self._registered_buy_fill_order_ids: set[str] = set()
        # order_ids this producer's own Consumer just created, by side: register_buy_fill_for_pnl_matching /
        # tag_sell_trade_with_fifo_entry only track these, since the order/trade notification channels also
        # report fills of any other order on the same symbol/account (e.g. manually placed ones), which
        # must not be treated as this bot's own cost-basis inventory. Discarded once consumed (fill/trade
        # processed) or on cancel (forget_own_order); otherwise these would grow unbounded over bot uptime.
        self._own_buy_order_ids: set[str] = set()
        self._own_sell_order_ids: set[str] = set()
        # sell_order_id -> [(buy_order_id, consumed_qty), ...] already tagged directly onto the sell
        # Order at creation time (via Order.associate_to_entry), using whatever was in the FIFO then.
        # Order.associated_entry_ids is copied onto its Trade at trade-creation time, which happens
        # before the Trade gets broadcast/persisted: unlike tagging the Trade post-hoc (too late to
        # ever be persisted, see tag_sell_trade_with_fifo_entry), this survives a bot restart. Tracked
        # here so tag_sell_trade_with_fifo_entry only tops up any additional quantity filled beyond
        # what was already known at creation (e.g. DCA: more buys filled after this sell was created),
        # and so a cancelled-before-fill sell can return its share to the FIFO (see forget_own_order).
        self._sell_creation_allocations: dict[str, list] = {}
        # guards save_pnl_matching_state() until load_pnl_matching_state() has run at least once:
        # on startup, the exchange replays historical trades through the same TradesChannel our
        # _trade_notification_callback listens on (sometimes without old_trade correctly set), which
        # would otherwise call save with this producer's still-empty freshly-constructed state and
        # overwrite the real persisted data on disk before it's ever loaded back in
        self._pnl_state_loaded: bool = False
        # same guard, for save_protection_state()/load_protection_state() (drawdown breaker latch +
        # high water mark, fill-rate cooldowns, pending relist, round-trip guard's last fill prices):
        # confirmed live that these are otherwise pure in-memory state, silently reset on every restart
        # -- including a latched drawdown breaker, whose whole point is a permanent halt pending manual
        # review, defeated if any unrelated restart (eg. deploying a different fix) quietly clears it
        self._protection_state_loaded: bool = False

        try:
            self._load_symbol_trading_config()
        except KeyError as e:
            error_message = f"Impossible to start {self.ORDERS_DESC} orders for {self.symbol}: missing " \
                            f"configuration in trading mode config file. "
            self.logger.exception(e, True, error_message)
            return
        if self.symbol_trading_config is None:
            return
        self.read_config()

        self.logger.debug(f"Loaded healthy config for {self.symbol}")
        self.healthy: bool = True
        self._last_disabled_trader_log_at: float = 0

    def _load_symbol_trading_config(self) -> bool:
        self.symbol_trading_config = self.trading_mode.get_pair_settings()[0]
        return True

    def read_config(self):
        self.order_book_distribution = self.trading_mode.get_order_book_distribution(self.symbol_trading_config)
        self.reference_price = reference_price_import.PriceSource(
            self.symbol_trading_config[self.trading_mode.REFERENCE_EXCHANGE],
            self.symbol
        )
        self.min_refresh_interval_seconds = float(
            self.symbol_trading_config.get(self.trading_mode.MIN_REFRESH_INTERVAL, 0)
        )
        self.max_base_budget = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_BASE_BUDGET, 0) or 0
        ))
        self.max_quote_budget = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_QUOTE_BUDGET, 0) or 0
        ))
        max_volatility_percent = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_VOLATILITY_PERCENT, 0) or 0
        ))
        self.volatility_checker = volatility_threshold.VolatilityThresholdChecker(
            symbol=self.symbol,
            period_in_minutes=float(self.symbol_trading_config.get(self.trading_mode.VOLATILITY_PERIOD_MINUTES, 60)),
            max_allowed_positive_percentage_change=max_volatility_percent,
            max_allowed_negative_percentage_change=max_volatility_percent,
        ) if max_volatility_percent > trading_constants.ZERO else None
        self.volatility_spread_multiplier = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.VOLATILITY_SPREAD_MULTIPLIER, 2) or 2
        ))
        self.target_base_ratio = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.TARGET_BASE_RATIO, "0.5") or "0.5"
        ))
        self.max_inventory_skew_percent = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_INVENTORY_SKEW_PERCENT, 0) or 0
        ))
        self.max_fill_rate_multiplier = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_FILL_RATE_MULTIPLIER, 0) or 0
        ))
        self.fill_rate_cooldown_seconds = float(
            self.symbol_trading_config.get(self.trading_mode.FILL_RATE_COOLDOWN_MINUTES, 15) or 15
        ) * common_constants.MINUTE_TO_SECONDS
        if self.max_fill_rate_multiplier > trading_constants.ZERO:
            fill_rate_window_minutes = float(
                self.symbol_trading_config.get(self.trading_mode.FILL_RATE_WINDOW_MINUTES, 5) or 5
            )
            self._buy_fill_rate_tracker = SideFillRateTracker(fill_rate_window_minutes)
            self._sell_fill_rate_tracker = SideFillRateTracker(fill_rate_window_minutes)
        else:
            self._buy_fill_rate_tracker = None
            self._sell_fill_rate_tracker = None
        reference_price_smoothing_window_seconds = float(
            self.symbol_trading_config.get(self.trading_mode.REFERENCE_PRICE_SMOOTHING_WINDOW_SECONDS, 0) or 0
        )
        self._reference_price_smoother = (
            ReferencePriceSmoother(reference_price_smoothing_window_seconds)
            if reference_price_smoothing_window_seconds > 0 else None
        )
        self.round_trip_guard_seconds = float(
            self.symbol_trading_config.get(self.trading_mode.ROUND_TRIP_GUARD_SECONDS, 0) or 0
        )
        self.max_portfolio_drawdown_percent = decimal.Decimal(str(
            self.symbol_trading_config.get(self.trading_mode.MAX_PORTFOLIO_DRAWDOWN_PERCENT, 0) or 0
        ))
        self.drawdown_confirmation_seconds = float(
            self.symbol_trading_config.get(self.trading_mode.DRAWDOWN_CONFIRMATION_SECONDS, 60) or 0
        )
        if len(self.exchange_manager.exchange_config.traded_symbols) > 1:
            error = (
                f"Multiple trading pair is not supported on {self.trading_mode.get_name()}. "
                f"Please select only one trading pair in configuration."
            )
            asyncio.create_task(
                self.sent_once_critical_notification(
                    "Configuration issue",
                    error
                )
            )
            raise ValueError(error)
        enabled_exchanges = trading_exchanges.get_enabled_exchanges(self.exchange_manager.config)
        if (
            self.reference_price.exchange != self.trading_mode.LOCAL_EXCHANGE_PRICE and
            self.reference_price.exchange not in enabled_exchanges
        ):
            error = (
                f"Reference exchange is missing from configuration. Please add {self.reference_price.exchange} to "
                f"configured exchanges or use another reference exchange."
            )
            asyncio.create_task(
                self.sent_once_critical_notification(
                    "Configuration issue",
                    error
                )
            )
            raise ValueError(error)

    async def start(self) -> None:
        await super().start()
        if self.healthy:
            await self.load_pnl_matching_state()
            await self.load_protection_state()
            await self._register_pair_requirement_on_reference_exchange()
            self.logger.debug(f"Initializing orders creation")
            await self._ensure_market_making_orders_and_reschedule()

    async def set_final_eval(self, matrix_id: str, cryptocurrency: str, symbol: str, time_frame, trigger_source: str):
        # nothing to do: this is not a strategy related trading mode
        pass

    async def _register_pair_requirement_on_reference_exchange(self):
        await trading_api.register_new_pairs_on_exchange(
            self.exchange_manager.exchange_name,
            trading_api.get_matrix_id_from_exchange_id(
                self.exchange_manager.exchange_name, self.exchange_manager.id
            ),
            [self.symbol],
            watch_only=True
        )

    def _schedule_order_refresh(self):
        # schedule order creation / health check
        asyncio.create_task(self._ensure_market_making_orders_and_reschedule())

    async def _ensure_market_making_orders_and_reschedule(self):
        if self.should_stop:
            return
        can_create_orders = (
            not trading_api.get_is_backtesting(self.exchange_manager)
            or trading_api.is_mark_price_initialized(self.exchange_manager, symbol=self.symbol)
        ) and (
            trading_api.get_portfolio(self.exchange_manager) != {}
            or trading_api.is_trader_simulated(self.exchange_manager)
        )
        if can_create_orders:
            try:
                if not await self._ensure_market_making_orders(
                    "initial trigger" if self.is_first_execution else "periodic trigger"
                ):
                    can_create_orders = False
            except asyncio.TimeoutError:
                can_create_orders = False
        if not self.should_stop:
            await self._reschedule_if_necessary(can_create_orders)

    async def _reschedule_if_necessary(self, can_create_orders: bool):
        if not can_create_orders:
            self.logger.info(
                f"Can't yet create initialize orders for {self.symbol}, retrying in {self.INIT_RETRY_TIMER} seconds"
            )
            # avoid spamming retries when price is not available
            self.scheduled_health_check = asyncio.get_event_loop().call_later(
                self.INIT_RETRY_TIMER,
                self._schedule_order_refresh
            )

    async def _ensure_market_making_orders(self, trigger_source: str, fill_replace: bool = False) -> bool:
        # can be called:
        #   - on initialization
        #   - when price moves beyond spread
        #   - when orders are filled
        if self.reconcile_missed_fills():
            await self.save_pnl_matching_state()
        _, _, _, current_price, symbol_market = await trading_personal_data.get_pre_order_data(
            self.exchange_manager,
            symbol=self.symbol,
            timeout=self.PRICE_FETCHING_TIMEOUT
        )
        return await self.create_state(current_price, symbol_market, trigger_source, False, fill_replace)

    async def create_state(
        self, current_price, symbol_market, trigger_source: str, force_full_refresh: bool,
        fill_replace: bool = False
    ) -> bool:
        if current_price is not None:
            async with self.trading_mode_trigger(skip_health_check=True):
                try:
                    if await self._handle_market_making_orders(
                        current_price, symbol_market, trigger_source, force_full_refresh, fill_replace
                    ):
                        self.is_first_execution = False
                        self._started_at = self.exchange_manager.exchange.get_exchange_current_time()
                        return True
                except trading_errors.TraderDisabledError as err:
                    current_time = self.exchange_manager.exchange.get_exchange_current_time()
                    current_minute_ts = current_time - current_time % (5 * common_constants.MINUTE_TO_SECONDS)
                    if self._last_disabled_trader_log_at < current_minute_ts:
                        # log warning at most once per 5 minutes to avoid spamming at each new price
                        self.logger.warning(str(err))
                        self._last_disabled_trader_log_at = current_minute_ts
                    return False
                except ValueError as err:
                    if self._last_error_at <= self._started_at:
                        # only log full exception every 1st time it occurs then use warnings to avoid flooding
                        # when on websockets
                        self.logger.exception(
                            err, True, f"Unexpected error when starting {self.symbol} trading mode: {err}"
                        )
                    else:
                        self.logger.warning(f"Skipped {self.symbol} orders update: {err}")
                    self._last_error_at = self.exchange_manager.exchange.get_exchange_current_time()
                    if "Missing volume" not in str(err):
                        # config error: should not happen, in this case, return true to skip auto reschedule
                        await self.sent_once_critical_notification(
                            "Configuration issue",
                            f"Impossible to start {self.symbol} market making "
                            f"on {self.exchange_manager.exchange_name}: {err}"
                        )
                        return True
                    # If missing volume at first execution: return False so a retry is scheduled
                    if self.is_first_execution:
                        return False
                    return True
        return False

    def _is_previous_plan_still_processing(self) -> bool:
        return self.latest_actions_plan is not None and not self.latest_actions_plan.processed.is_set()

    @trading_modes.enabled_trader_only(raise_when_disabled=True)
    async def _handle_market_making_orders(
        self, current_price, symbol_market, trigger_source: str, force_full_refresh: bool,
        fill_replace: bool = False
    ):
        # 1. get price from external source
        reference_price = await self._get_reference_price()
        if not reference_price:
            method = self.logger.info if self.is_first_execution else self.logger.error
            method(
                f"Skipped trigger: can't compute {self.symbol} reference price for"
                f" {self.exchange_manager.exchange_name}: {reference_price=}"
            )
            return False
        daily_base_volume, daily_quote_volume = await self._get_daily_volume(reference_price)
        if not all(v and not v.is_nan() for v in (daily_base_volume, daily_quote_volume)):
            method = self.logger.info if self.is_first_execution else self.logger.error
            method(
                f"Skipped trigger: can't compute {self.symbol} daily volume for"
                f" {self.exchange_manager.exchange_name}: {daily_base_volume=} {daily_quote_volume=}"
            )
            return False
        base, quote = symbol_util.parse_symbol(self.symbol).base_and_quote()
        self.logger.info(
            f"Trigger for {self.symbol} on {self.exchange_manager.exchange_name}. Ref price: {float(reference_price)} "
            f"daily {base} vol: {octobot_commons.pretty_printer.get_min_string_from_number(daily_base_volume)} "
            f"daily {quote} vol: {octobot_commons.pretty_printer.get_min_string_from_number(daily_quote_volume)} "
            f"[trigger source: {trigger_source}]"
        )
        open_orders = self.get_market_making_orders()
        require_data_refresh = False
        if self._is_previous_plan_still_processing():
            # if previous plan is still processing but being cancelled: skip call (another one is waiting for cancel)
            skip_exec = self.latest_actions_plan.cancelled
            # if previous plan is still processing and not being cancelled: check if cancel is required
            if not self.latest_actions_plan.cancelled:
                # only cancel latest plan if outdated and still processing, otherwise ignore signal
                previous_plan_orders = [
                    action.order_data
                    for action in self.latest_actions_plan.order_actions
                    if isinstance(action, CreateOrderAction)
                ]
                previous_plan_cancelled_orders = [
                    action.order
                    for action in self.latest_actions_plan.order_actions
                    if isinstance(action, CancelOrderAction)
                ]
                remaining_open_orders = [
                    order
                    for order in open_orders
                    if order not in previous_plan_cancelled_orders
                ]
                if self._get_orders_to_cancel(previous_plan_orders + remaining_open_orders, reference_price):
                    # cancel previous plan
                    self.latest_actions_plan.cancelled = True
                    if self.latest_actions_plan.cancellable:
                        self.logger.debug(
                            f"Cancelling previous plan after {reference_price} {self.symbol} price update for "
                            f"{self.exchange_manager.exchange_name}: orders are outdated "
                            f"[trigger source: {trigger_source}]."
                        )
                    else:
                        self.logger.debug(
                            f"Waiting for non-cancellable action plan to complete: {reference_price} {self.symbol} "
                            f"price update for {self.exchange_manager.exchange_name}: orders are outdated "
                            f"[trigger source: {trigger_source}]."
                        )
                    try:
                        waiting_plan = self.latest_actions_plan
                        await asyncio.wait_for(waiting_plan.processed.wait(), self.ORDER_ACTION_TIMEOUT)
                        if (
                            self.latest_actions_plan is not waiting_plan
                            and not self.latest_actions_plan.processed.is_set()
                        ):
                            # plan just changed, skip this update
                            self.logger.debug(
                                f"Skip {self.symbol} {self.exchange_manager.exchange_name} plan execution: a new"
                                f"plan is already being executed [trigger source: {trigger_source}]"
                            )
                            skip_exec = True
                        else:
                            self.logger.debug(
                                f"Continuing {reference_price} {self.symbol} after latest action plan cancel "
                                f"[trigger source: {trigger_source}]"
                            )
                    except asyncio.TimeoutError:
                        # don't continue, next refresh will take care of it
                        self.logger.debug(
                            f"Timeout when waiting for {reference_price} {self.symbol} latest action plan: "
                            f"{str(self.latest_actions_plan)} [trigger source: {trigger_source}]"
                        )
                        skip_exec = True
                    finally:
                        require_data_refresh = True
                else:
                    skip_exec = True
            if skip_exec:
                # let previous plan execute, ignore signal
                self.logger.debug(
                    f"Ignored {reference_price} {self.symbol} price update for {self.exchange_manager.exchange_name} "
                    f"while previous orders plan is still processing [trigger source: {trigger_source}]"
                )
                return False

        if require_data_refresh:
            # update reference price in case it changed
            reference_price = await self._get_reference_price()
            if not reference_price:
                self.logger.error(
                    f"Can't compute reference price for {self.exchange_manager.exchange_name}: after waiting "
                    f"for previous plan processing: {reference_price=}"
                )
                return False
            # update open orders in case it changed after waiting
            open_orders = self.get_market_making_orders()

        sorted_orders = self._sort_orders(open_orders)
        available_base, available_quote = self._clamp_to_budget(*self._get_available_funds())
        theoretically_available_base, theoretically_available_quote = self._clamp_to_budget(
            *self._get_all_theoretically_available_funds(open_orders)
        )
        self.logger.debug(
            f"MM available {self.symbol} funds: {base}: {float(available_base)} {quote}: {float(available_quote)}"
        )
        await self._check_portfolio_drawdown_breaker(reference_price)

        # 2. cancel outdated orders
        outdated_orders = self._get_orders_to_cancel(sorted_orders, reference_price)
        # a tripped drawdown breaker is a full, both-sides halt: reuse the exact same "paused side"
        # plumbing the fill-rate breaker already has (outdated-order cancellation + count-0 override)
        # instead of a separate code path
        drawdown_breaker_active = self._is_drawdown_breaker_active()
        buy_breaker_active = drawdown_breaker_active or self._is_fill_rate_breaker_active(
            trading_enums.TradeOrderSide.BUY
        )
        sell_breaker_active = drawdown_breaker_active or self._is_fill_rate_breaker_active(
            trading_enums.TradeOrderSide.SELL
        )
        if buy_breaker_active or sell_breaker_active:
            # a paused side's resting orders should be pulled too, not just excluded from future creates:
            # they were quoted before the breaker triggered and could still get hit during a sweep
            outdated_order_ids = {o.order_id for o in outdated_orders}
            for order in sorted_orders:
                if order.order_id in outdated_order_ids:
                    continue
                if (
                    (buy_breaker_active and order.side == trading_enums.TradeOrderSide.BUY)
                    or (sell_breaker_active and order.side == trading_enums.TradeOrderSide.SELL)
                ):
                    outdated_orders.append(order)
                    outdated_order_ids.add(order.order_id)
        if outdated_orders:
            self.logger.info(
                f"{len(outdated_orders)} outdated orders for {self.symbol} on {self.exchange_manager.exchange_name} (trigger_source: {trigger_source}): "
                f"{[str(o) for o in outdated_orders]}"
            )

        # get ideal distribution: widen the spread when the volatility guard is triggered to reduce
        # adverse-selection risk instead of fully pausing quoting; skew volumes toward reducing an
        # existing base/quote imbalance; pause (count=0) a side that just absorbed an abnormal fill burst
        bid_skew_scale, ask_skew_scale = self._get_inventory_skew(available_base, available_quote, reference_price)
        spread_multiplier = (
            self.volatility_spread_multiplier
            if self._is_volatility_guard_triggered(reference_price) else trading_constants.ONE
        )
        distribution_to_use = self.order_book_distribution
        if (
            spread_multiplier != trading_constants.ONE
            or bid_skew_scale != trading_constants.ONE
            or ask_skew_scale != trading_constants.ONE
            or buy_breaker_active
            or sell_breaker_active
        ):
            distribution_to_use = self.trading_mode.get_order_book_distribution(
                self.symbol_trading_config,
                spread_multiplier=spread_multiplier,
                bid_volume_scale=bid_skew_scale,
                ask_volume_scale=ask_skew_scale,
                bids_count_override=0 if buy_breaker_active else None,
                asks_count_override=0 if sell_breaker_active else None,
            )
        ideal_distribution = distribution_to_use.compute_distribution(
            reference_price,
            daily_base_volume, daily_quote_volume,
            symbol_market,
            available_base=theoretically_available_base, available_quote=theoretically_available_quote,
        )
        # hard price clamp: never let a recompute price a new order worse than the bot's own very
        # recent fill on the other side, regardless of what the reference price is doing
        self._apply_round_trip_guard(ideal_distribution)
        # update last target orders count
        self.last_target_sell_orders_count = len(ideal_distribution.asks)
        self.last_target_buy_orders_count = len(ideal_distribution.bids)
        cancelled_orders = created_orders = []
        missing_all_orders_sides = []
        try:
            if force_full_refresh:
                raise order_book_distribution.FullBookRebalanceRequired("Forced full refresh")
            book_orders_after_swaps, cancelled_orders, created_orders = (
                self._get_swapped_book_orders(
                    sorted_orders, outdated_orders, available_base, available_quote, reference_price,
                    ideal_distribution, daily_base_volume, daily_quote_volume
                )
            )
            is_spread_according_to_config = ideal_distribution.is_spread_according_to_config(
                book_orders_after_swaps, open_orders
            )
            # Compute distance from distribution.
            # Warning: filled orders result in more funds being available, which can create full order book rebalance as
            # distance from ideal would become too large. This can happen when the order book depth is far from the required
            # value.
            distance_from_ideal_after_swaps = ideal_distribution.get_shape_distance_from(
                book_orders_after_swaps, theoretically_available_base, theoretically_available_quote,
                reference_price, daily_base_volume, daily_quote_volume, trigger_source
            )
            can_just_replace_a_few_orders = is_spread_according_to_config and (
                distance_from_ideal_after_swaps < self.replace_whole_book_distance_threshold
            )
            if fill_replace and not can_just_replace_a_few_orders:
                # On fill, skip the depth/volume distance check: only replace the missing order,
                # don't cancel all remaining open orders.
                self.logger.info(
                    f"Fill-replace: overriding distance check (was {distance_from_ideal_after_swaps}) "
                    f"[trigger source: {trigger_source}]"
                )
                can_just_replace_a_few_orders = True
        except order_book_distribution.MissingOrderException as err:
            orders = []
            if isinstance(err, order_book_distribution.MissingAllOrders):
                orders = ideal_distribution.asks + ideal_distribution.bids
                missing_all_orders_sides.extend((trading_enums.TradeOrderSide.BUY, trading_enums.TradeOrderSide.SELL))
            elif isinstance(err, order_book_distribution.MissingAllAsks):
                orders = ideal_distribution.asks
                missing_all_orders_sides.append(trading_enums.TradeOrderSide.SELL)
            elif isinstance(err, order_book_distribution.MissingAllBids):
                orders = ideal_distribution.bids
                missing_all_orders_sides.append(trading_enums.TradeOrderSide.BUY)
            # ideal_distribution.asks/bids are sized straight from configured order_quote_amount /
            # total_liquidity_quote_amount targets, independent of what's actually held (unlike the
            # normal incremental-swap path, which already caps via _get_total_volume_to_use): a
            # rebuild triggered right after a big fill (e.g. this exact side going from 0 open orders
            # to needing a full rebuild) can target every rung at "however much the reference price
            # says that budget buys", which can each individually exceed what was actually just
            # bought/held, causing every single order on that side to be rejected by the exchange and
            # leaving the fill's inventory completely unlisted. Clip them to what's actually available.
            self._cap_ideal_orders_to_available_funds(orders, available_base, available_quote)
            # no open order but can create some if the total amount of orders is > 0
            # => means we have the funds to create those orders, we should create them
            self.logger.info(
                f"Missing orders on {2 if isinstance(err, order_book_distribution.MissingAllOrders) else 1} "
                f"side: {err.__class__.__name__}"
            )
            is_spread_according_to_config = False
            distance_from_ideal_after_swaps = trading_constants.ONE
            can_just_replace_a_few_orders = not sum(o.amount for o in orders) > trading_constants.ZERO
        except order_book_distribution.FullBookRebalanceRequired as err:
            cancelled_orders = created_orders = []
            is_spread_according_to_config = True
            distance_from_ideal_after_swaps = trading_constants.ONE
            can_just_replace_a_few_orders = False
            self.logger.info(f"Scheduling full order book refresh: {err}")

        # sides that are only "missing" because the fill-rate circuit breaker intentionally paused
        # them: not a real funds/config issue, so they shouldn't raise a critical notification
        missing_orders_sides_to_notify = [
            side for side in missing_all_orders_sides if not self._is_fill_rate_breaker_active(side)
        ]

        if can_just_replace_a_few_orders:
            if sum(o.amount for o in created_orders) <= trading_constants.ZERO:
                # no order can be created (not enough funds)
                created_orders = []
                if missing_orders_sides_to_notify:
                    await self._send_missing_funds_critical_notification(missing_orders_sides_to_notify)
                self.logger.info(
                    f"No order to create (order amounts is 0), leaving book as is [trigger source: {trigger_source}]"
                )
            elif not self._can_create_all_order(created_orders, symbol_market):
                # if orders can't be created (because too small for example), then recreate the whole book to
                # create all orders
                self.logger.warning(
                    f"Missing funds: few orders can't be created, resizing book instead [trigger source: {trigger_source}]"
                )
                can_just_replace_a_few_orders = False

        if can_just_replace_a_few_orders:
            # A. Threshold is not met
            if not (outdated_orders or cancelled_orders or created_orders):
                # A.1: no order to replace according to the normal recompute. Still fall through to the
                # common scheduling tail (instead of returning here) when a buy fill hasn't been fully
                # relisted yet: _apply_pending_relist will inject the missing sell into an empty plan.
                if self._pending_relist_base_amount <= trading_constants.ZERO:
                    self.logger.debug(
                        f"{self.symbol} {self.exchange_manager.exchange_name} orders are up to date "
                        f"[trigger source: {trigger_source}]"
                    )
                    return True
                order_actions_plan = OrdersUpdatePlan()
            else:
                # A.2: orders are just created to fill the order book
                self.logger.info(
                    f"Replacing {self.symbol} {self.exchange_manager.exchange_name} missing orders: "
                    f"{len(outdated_orders)} outdated orders, {len(cancelled_orders)} cancelled_orders, "
                    f"{len(created_orders)} created_orders spread conform to config: {is_spread_according_to_config} "
                    f"[trigger source: {trigger_source}]"
                )
                order_actions_plan = self._get_create_missing_orders_plan(
                    outdated_orders, cancelled_orders, created_orders
                )
        else:
            # B. A full order book replacement is required if new orders can fix the issue
            if len(missing_all_orders_sides) != 1 or (
                len(missing_all_orders_sides) == 1 and ideal_distribution.can_create_at_least_one_order(
                    missing_all_orders_sides, symbol_market
                )
            ):
                # B.1: Orders should and can be replaced: replaced them one by one
                self.logger.info(
                    f"Re-creating the whole {self.symbol} {self.exchange_manager.exchange_name} order book: book is too "
                    f"different from configuration (distance: {distance_from_ideal_after_swaps}) "
                    f"[trigger source: {trigger_source}]"
                )
            else:
                # B.2: Orders can't be replaced: they are not following exchange requirements: skip them
                for side in missing_all_orders_sides:
                    # filter out orders
                    created_orders = [
                        order for order in created_orders
                        if order.side != side
                    ]
                    # remove filtered orders from ideal_distribution in case an action plan gets created
                    if side == trading_enums.TradeOrderSide.BUY:
                        ideal_distribution.bids.clear()
                    else:
                        ideal_distribution.asks.clear()
                skip_iteration = not created_orders and not cancelled_orders
                error_details = (
                    await self._send_missing_funds_critical_notification(missing_orders_sides_to_notify)
                    if missing_orders_sides_to_notify else ""
                )
                if error_details:
                    self.logger.warning(f"{'Skipped iteration: ' if skip_iteration else ''}{error_details}")
                if skip_iteration:
                    # all the orders to create can't actually be created and there is nothing to replace: nothing to do
                    await self.save_protection_state()
                    return True
            # create action plan from ideal distribution
            order_actions_plan = self._get_replace_full_book_plan(
                outdated_orders, sorted_orders, ideal_distribution
            )

        # guaranteed post-buy relist: make sure recently bought inventory is (at least) covered by an
        # ask in this very plan, even when the normal recompute's steady-state ask sizing wouldn't
        # otherwise reflect a sudden windfall from an abnormal buy fill.
        # Skipped while the sell side is breaker-paused (fill-rate or drawdown): confirmed live that
        # this guarantee was unconditionally injecting/bumping a sell CreateOrderAction every cycle,
        # completely defeating the fill-rate breaker's "pause sell quoting" -- a sell-side sweep kept
        # triggering the breaker every ~15 minutes while sell orders kept being created the whole time
        # anyway. The pending amount is preserved (not drained) so it's honored once the pause lifts.
        if not sell_breaker_active:
            self._apply_pending_relist(order_actions_plan, reference_price, symbol_market, available_base)

        order_actions_plan.trigger_source = trigger_source
        # 4. push orders creation and cancel plan
        await self._schedule_order_actions(order_actions_plan, current_price, symbol_market)
        await self.save_protection_state()
        return True

    async def _send_missing_funds_critical_notification(self, missing_all_orders_sides) -> str:
        base, quote = symbol_util.parse_symbol(self.symbol).base_and_quote()
        required_funds = []
        for side in missing_all_orders_sides:
            if side == trading_enums.TradeOrderSide.BUY:
                required_funds.append(quote)
            else:
                required_funds.append(base)
        if required_funds:
            missing_funds = ' and '.join(required_funds)
            error_details = (
                f"Impossible to create {self.symbol} {' and '.join([s.value for s in missing_all_orders_sides])} "
                f"orders: missing available funds to comply with {self.exchange_manager.exchange_name} "
                f"minimal order size rules. Additional {missing_funds} required."
            )
            await self.sent_once_critical_notification(f"More {missing_funds} required", error_details)
            return error_details
        return ""

    def _can_create_all_order(self, created_orders: list[order_book_distribution.BookOrderData], symbol_market):
        for order in created_orders:
            if not trading_personal_data.decimal_check_and_adapt_order_details_if_necessary(
                order.amount,
                order.price,
                symbol_market
            ):
                self.logger.info(f"{order} can't be created: {order.amount=} or {order.price=} are too small")
                return False
        return True

    def _get_swapped_book_orders(
        self, sorted_orders, outdated_orders, available_base,
        available_quote, reference_price, ideal_distribution,
        daily_base_volume, daily_quote_volume
    ):
        remaining_orders = [o for o in sorted_orders if o not in outdated_orders]
        remaining_orders_data = [
            order_book_distribution.BookOrderData(
                o.origin_price,
                o.origin_quantity,
                o.side,
            )
            for o in remaining_orders
        ]
        remaining_order_prices = [o.price for o in remaining_orders_data]
        updated_book_orders: list[order_book_distribution.BookOrderData] = (
            ideal_distribution.infer_full_order_data_after_swaps(
                remaining_orders_data, outdated_orders, available_base,
                available_quote, reference_price, daily_base_volume, daily_quote_volume
            )
        )
        created_orders = [
            order
            for order in updated_book_orders
            if order.price not in remaining_order_prices
        ]
        updated_book_order_prices = [o.price for o in updated_book_orders]
        cancelled_orders = [
            order
            for order in remaining_orders
            if order.origin_price not in updated_book_order_prices
        ]
        return updated_book_orders, cancelled_orders, created_orders

    def _get_create_missing_orders_plan(
        self,
        outdated_orders: list[trading_personal_data.Order],
        cancelled_orders: list[trading_personal_data.Order],
        created_orders: list[order_book_distribution.BookOrderData]
    ) -> OrdersUpdatePlan:
        # 1. cancel outdated orders
        orders_actions: list[OrderAction] = [CancelOrderAction(order) for order in outdated_orders]
        # 2. replace orders
        orders_actions += self._get_alternated_cancel_and_create_order_actions(
            cancelled_orders, created_orders, False
        )
        return OrdersUpdatePlan(orders_actions)

    def _get_replace_full_book_plan(
        self,
        outdated_orders: list[trading_personal_data.Order],
        existing_orders: list[trading_personal_data.Order],
        ideal_distribution: order_book_distribution.OrderBookDistribution
    ) -> OrdersUpdatePlan:
        # 1. cancel outdated orders
        orders_actions: list[OrderAction] = [CancelOrderAction(order) for order in outdated_orders]
        cancelled_orders = [o for o in existing_orders if o not in outdated_orders]
        # 2. recreate orders
        orders_actions += self._get_alternated_cancel_and_create_order_actions(
            cancelled_orders, ideal_distribution.asks + ideal_distribution.bids, True
        )
        return OrdersUpdatePlan(orders_actions, cancellable=False)

    def _get_alternated_cancel_and_create_order_actions(
        self,
        cancelled_orders: list[trading_personal_data.Order],
        created_orders: list[order_book_distribution.BookOrderData],
        cancel_closer_orders_first_from_second_cancel: bool,
    ):
        orders_actions: list[OrderAction] = []
        cancelled_buy_orders, created_buy_orders, cancelled_sell_orders, created_sell_orders = \
            self._get_prioritized_orders(
                cancelled_orders, created_orders, cancel_closer_orders_first_from_second_cancel
            )
        # alternate between cancel and create to "move" orders to their new price
        for i in range(max(
            len(cancelled_buy_orders), len(created_buy_orders), len(cancelled_sell_orders), len(created_sell_orders)
        )):
            if i < len(cancelled_buy_orders):
                orders_actions.append(CancelOrderAction(cancelled_buy_orders[i]))
            if i < len(cancelled_sell_orders):
                orders_actions.append(CancelOrderAction(cancelled_sell_orders[i]))
            if i < len(created_buy_orders):
                orders_actions.append(CreateOrderAction.from_book_order_data(self.symbol, created_buy_orders[i]))
            if i < len(created_sell_orders):
                orders_actions.append(CreateOrderAction.from_book_order_data(self.symbol, created_sell_orders[i]))
        return orders_actions

    def _get_prioritized_orders(
        self,
        cancelled_orders: list[trading_personal_data.Order],
        created_orders: list[order_book_distribution.BookOrderData],
        cancel_closer_orders_first_from_second_cancel: bool,
    ):
        # 1st cancelled order is always the furthest from spread.
        cancelled_buy_orders = sorted(
            [o for o in cancelled_orders if o.side is trading_enums.TradeOrderSide.BUY],
            key=lambda o: o.origin_price,  # lowest first
        )
        cancelled_sell_orders = sorted(
            [o for o in cancelled_orders if o.side is trading_enums.TradeOrderSide.SELL],
            key=lambda o: o.origin_price, reverse=True,  # highest first
        )
        if cancel_closer_orders_first_from_second_cancel:
            # 2nd cancelled order onwards are either start from the spread or from the outer orders
            if len(cancelled_buy_orders) > 1:
                cancelled_buy_orders = [cancelled_buy_orders[0]] + list(reversed(cancelled_buy_orders[1:]))
            if len(cancelled_sell_orders) > 1:
                cancelled_sell_orders = [cancelled_sell_orders[0]] + list(reversed(cancelled_sell_orders[1:]))
        created_buy_orders = order_book_distribution.get_sorted_sided_orders(
            [o for o in created_orders if o.side is trading_enums.TradeOrderSide.BUY],
            True  # highest first
        )

        created_sell_orders = order_book_distribution.get_sorted_sided_orders(
            [o for o in created_orders if o.side is trading_enums.TradeOrderSide.SELL],
            True  # lowest first
        )
        return (
            cancelled_buy_orders, created_buy_orders, cancelled_sell_orders, created_sell_orders
        )

    def _get_orders_to_cancel(
        self,
        open_orders: list[typing.Union[trading_personal_data.Order, OrderData]],
        reference_price: decimal.Decimal
    ) -> list[trading_personal_data.Order]:
        return [
            order
            for order in open_orders
            if self._is_outdated(
                order.origin_price if isinstance(order, trading_personal_data.Order) else order.price,
                order.side,
                reference_price
            )
        ]

    def _is_outdated(
        self, order_price: decimal.Decimal, side: trading_enums.TradeOrderSide, reference_price: decimal.Decimal
    ) -> bool:
        if side == trading_enums.TradeOrderSide.BUY:
            return order_price > reference_price
        return order_price < reference_price

    def _sort_orders(self, open_orders: list) -> list:
        """
        Sort orders from the closest to the farthest from spread starting with buy orders
        """
        buy_orders = [o for o in open_orders if o.side == trading_enums.TradeOrderSide.BUY]
        sell_orders = [o for o in open_orders if o.side == trading_enums.TradeOrderSide.SELL]
        return (
            sorted(buy_orders, key=lambda o: o.origin_price, reverse=True)
            + sorted(sell_orders, key=lambda o: o.origin_price)
        )

    @classmethod
    def get_should_cancel_loaded_orders(cls):
        return False

    async def _schedule_order_actions(self, order_actions_plan: OrdersUpdatePlan, current_price, symbol_market):
        if self.should_stop:
            self.logger.info(
                f"Skipping scheduling order actions for {self.symbol} {self.exchange_manager.exchange_name}: "
                f"bot should stop"
            )
            return
        self.logger.info(
            f"Scheduling {self.symbol} {self.exchange_manager.exchange_name} {str(order_actions_plan)} using "
            f"current price: {current_price}"
        )
        data = {
            MarketMakingTradingModeConsumer.ORDER_ACTIONS_PLAN_KEY: order_actions_plan,
            MarketMakingTradingModeConsumer.CURRENT_PRICE_KEY: current_price,
            MarketMakingTradingModeConsumer.SYMBOL_MARKET_KEY: symbol_market,
        }
        self.latest_actions_plan = order_actions_plan
        await self.submit_trading_evaluation(
            cryptocurrency=self.trading_mode.cryptocurrency,
            symbol=self.trading_mode.symbol,
            time_frame=None,
            state=trading_enums.EvaluatorStates.NEUTRAL,
            data=data
        )

    def _get_orders_to_create(
        self,
        reference_price: decimal.Decimal,
        daily_base_volume: decimal.Decimal, daily_quote_volume: decimal.Decimal,
        available_base: decimal.Decimal, available_quote: decimal.Decimal,
        symbol_market: dict
    ) -> list[OrderData]:
        orders = []
        distribution = self.order_book_distribution.compute_distribution(
            reference_price,
            daily_base_volume, daily_quote_volume,
            symbol_market,
            available_base=available_base, available_quote=available_quote,
        )
        asks = collections.deque(
            OrderData(
                trading_enums.TradeOrderSide.SELL,
                book_order.amount,
                book_order.price,
                self.symbol,

            )
            for book_order in distribution.asks
        )
        bids = collections.deque(
            OrderData(
                trading_enums.TradeOrderSide.BUY,
                book_order.amount,
                book_order.price,
                self.symbol,

            )
            for book_order in distribution.bids
        )
        self.logger.info(
            f"{self.symbol} {self.exchange_manager.exchange_name} target market marking orders: "
            f"{len(bids)} bids & {len(asks)} asks: {bids=} {asks=}"
        )
        # alternate by and sell orders to create book from the inside out
        while asks and bids:
            orders.append(asks.pop())
            orders.append(bids.pop())
        # add remaining orders if any
        if asks:
            orders += list(asks)
        if bids:
            orders += list(bids)
        return orders

    async def _get_daily_volume(self, reference_price: decimal.Decimal) -> (decimal.Decimal, decimal.Decimal):
        symbol_data = self.exchange_manager.exchange_symbols_data.get_exchange_symbol_data(
            self.symbol, allow_creation=False
        )
        try:
            base_vol, quote_vol = trading_api.get_daily_base_and_quote_volume(symbol_data, reference_price)
            if base_vol and not base_vol.is_nan() and quote_vol and not quote_vol.is_nan():
                return base_vol, quote_vol
        except (ValueError, Exception):
            pass
        # Fallback: fetch 24h ticker directly from CCXT
        try:
            client = self.exchange_manager.exchange.connector.client
            ticker = await client.fetch_ticker(self.symbol)
            base_vol = decimal.Decimal(str(ticker.get("baseVolume") or 0))
            quote_vol = decimal.Decimal(str(ticker.get("quoteVolume") or 0))
            if base_vol and not base_vol.is_nan() and base_vol > 0:
                if not quote_vol or quote_vol.is_nan() or quote_vol <= 0:
                    quote_vol = base_vol * reference_price
                return base_vol, quote_vol
        except Exception:
            pass
        raw_quote_amount = (
            self.symbol_trading_config.get(self.trading_mode.ORDER_QUOTE_AMOUNT, 0)
            or self.symbol_trading_config.get(self.trading_mode.TOTAL_LIQUIDITY_QUOTE_AMOUNT, 0)
        )
        if raw_quote_amount and reference_price:
            order_quote = decimal.Decimal(str(raw_quote_amount))
            bids_count = int(self.symbol_trading_config.get(self.trading_mode.BIDS_COUNT, 5))
            asks_count = int(self.symbol_trading_config.get(self.trading_mode.ASKS_COUNT, 5))
            quote_vol = order_quote * (bids_count + asks_count) * 2
            base_vol = quote_vol / reference_price
            return base_vol, quote_vol
        raise ValueError(
            f"Missing volume for {self.symbol} on {self.exchange_manager.exchange_name}. "
            f"{reference_price=}"
        )

    def _is_volatility_guard_triggered(self, reference_price: decimal.Decimal) -> bool:
        if self.volatility_checker is None:
            return False
        is_triggered, reason = self.volatility_checker.on_new_price(reference_price)
        if is_triggered:
            current_time = self.exchange_manager.exchange.get_exchange_current_time()
            current_minute_ts = current_time - current_time % (5 * common_constants.MINUTE_TO_SECONDS)
            if self._last_volatility_guard_log_at < current_minute_ts:
                # log warning at most once per 5 minutes to avoid spamming at each new price
                self.logger.warning(
                    f"{self.symbol} volatility guard triggered: {reason} Widening spread by "
                    f"{float(self.volatility_spread_multiplier)}x until volatility subsides."
                )
                self._last_volatility_guard_log_at = current_minute_ts
        return is_triggered

    def _get_inventory_skew(
        self, available_base: decimal.Decimal, available_quote: decimal.Decimal, reference_price: decimal.Decimal
    ) -> (decimal.Decimal, decimal.Decimal):
        """
        Returns (bid_volume_scale, ask_volume_scale), each in [1 - max_inventory_skew_percent/100, 1]:
        shrinks whichever side's normal quoting would worsen an existing base/quote imbalance relative
        to target_base_ratio (buying more while already base-heavy, selling more while already
        quote-heavy). Never grows the other side: that's already bounded by available funds elsewhere.
        """
        if self.max_inventory_skew_percent <= trading_constants.ZERO or reference_price <= trading_constants.ZERO:
            return trading_constants.ONE, trading_constants.ONE
        base_value = available_base * reference_price
        total_value = base_value + available_quote
        if total_value <= trading_constants.ZERO:
            return trading_constants.ONE, trading_constants.ONE
        base_weight = base_value / total_value
        deviation = base_weight - self.target_base_ratio
        # normalize so a deviation reaching the furthest possible extreme (all base or all quote,
        # given the target) maps to a full-strength skew of 1
        normalizer = (
            self.target_base_ratio if deviation < trading_constants.ZERO
            else (trading_constants.ONE - self.target_base_ratio)
        )
        if normalizer <= trading_constants.ZERO:
            return trading_constants.ONE, trading_constants.ONE
        skew = max(decimal.Decimal("-1"), min(trading_constants.ONE, deviation / normalizer))
        skew_ratio = self.max_inventory_skew_percent / trading_constants.ONE_HUNDRED
        bid_scale = trading_constants.ONE - (max(skew, trading_constants.ZERO) * skew_ratio)
        ask_scale = trading_constants.ONE - (max(-skew, trading_constants.ZERO) * skew_ratio)
        return bid_scale, ask_scale

    def _apply_round_trip_guard(
        self, ideal_distribution: order_book_distribution.OrderBookDistribution
    ) -> None:
        """
        For a short cooldown after a fill, refuses to price a new order on the opposite side worse than
        that fill (adjusted by min_spread): after a sell fill at price P, no bid may price above
        P * (1 - min_spread); after a buy fill at price P, no ask may price below P * (1 + min_spread).
        Defends against a fast buy-the-ask/nudge-the-price-up/sell-the-bid round trip that realizes a
        loss on every repetition regardless of how small each price step is (speed, not size, is what
        makes it work) -- unlike reference price smoothing or the fill-rate breaker, this is a hard,
        deterministic per-order price clamp rather than a statistical/threshold trigger.
        """
        if self.round_trip_guard_seconds <= trading_constants.ZERO:
            return
        current_time = self.exchange_manager.exchange.get_exchange_current_time()
        last_sell = self._last_fill_price_by_side.get(trading_enums.TradeOrderSide.SELL)
        if last_sell is not None and current_time - last_sell[1] <= self.round_trip_guard_seconds:
            max_bid_price = last_sell[0] * (trading_constants.ONE - self.order_book_distribution.min_spread)
            for order in ideal_distribution.bids:
                if order.price > max_bid_price:
                    self.logger.info(
                        f"Round-trip guard: clamping {self.symbol} bid from {order.price} to {max_bid_price} "
                        f"(would have priced worse than the last sell fill at {last_sell[0]})"
                    )
                    order.price = max_bid_price
        last_buy = self._last_fill_price_by_side.get(trading_enums.TradeOrderSide.BUY)
        if last_buy is not None and current_time - last_buy[1] <= self.round_trip_guard_seconds:
            min_ask_price = last_buy[0] * (trading_constants.ONE + self.order_book_distribution.min_spread)
            for order in ideal_distribution.asks:
                if order.price < min_ask_price:
                    self.logger.info(
                        f"Round-trip guard: clamping {self.symbol} ask from {order.price} to {min_ask_price} "
                        f"(would have priced worse than the last buy fill at {last_buy[0]})"
                    )
                    order.price = min_ask_price

    def _record_fill_for_round_trip_guard(
        self, side: trading_enums.TradeOrderSide, filled_price: decimal.Decimal
    ) -> None:
        if self.round_trip_guard_seconds <= trading_constants.ZERO or filled_price <= trading_constants.ZERO:
            return
        self._last_fill_price_by_side[side] = (
            filled_price, self.exchange_manager.exchange.get_exchange_current_time()
        )

    def _record_cancel_for_self_cross_guard(
        self, side: trading_enums.TradeOrderSide, cancelled_price: decimal.Decimal
    ) -> None:
        # see CANCEL_CONFIRMATION_GRACE_SECONDS: keep this cancelled price "dangerous" for a short
        # grace period even though it's already gone from the local open orders, in case the exchange
        # hasn't actually removed it from the live book yet
        self._recently_cancelled_by_side[side].append(
            (cancelled_price, self.exchange_manager.exchange.get_exchange_current_time())
        )

    def _get_recently_cancelled_opposite_prices(
        self, opposite_side: trading_enums.TradeOrderSide
    ) -> list:
        now = self.exchange_manager.exchange.get_exchange_current_time()
        fresh = [
            (price, cancelled_at) for price, cancelled_at in self._recently_cancelled_by_side[opposite_side]
            if now - cancelled_at <= self.CANCEL_CONFIRMATION_GRACE_SECONDS
        ]
        self._recently_cancelled_by_side[opposite_side] = fresh  # prune expired entries while we're at it
        return [price for price, _ in fresh]

    def _is_drawdown_breaker_active(self) -> bool:
        return self._drawdown_breaker_triggered

    async def _check_portfolio_drawdown_breaker(self, reference_price: decimal.Decimal) -> None:
        """
        Last-resort kill switch: tracks this strategy's managed portfolio value (quote terms) against
        its rolling high-water mark. A real, sustained loss -- caused by any mechanism, including ones
        the other protections above weren't designed for -- eventually shows up here as a drawdown, so
        this catches it by outcome rather than by cause. Once triggered it latches permanently for this
        producer's lifetime: no cooldown, no auto-resume, matching "stop if it can't counter it" rather
        than the self-healing behavior of the other guards.

        Uses the exchange-synced total balance (available + locked in any open order) rather than a
        locally reconstructed "available funds + reserved-per-open-order" estimate: the latter drifted
        under heavy order replace churn even with zero fills, since it depends on the local open-orders
        snapshot staying in lockstep with the exchange.

        The exchange-reported total is itself not atomic during order replace churn either: observed
        live, a currency's reported total swung by several real dollars across consecutive balance
        syncs with zero trades in between, while dozens of create/cancel order actions were in flight
        for this symbol -- so a quiet window after the last order action is also required below.
        """
        if self.max_portfolio_drawdown_percent <= trading_constants.ZERO or self._drawdown_breaker_triggered:
            return
        if reference_price <= trading_constants.ZERO:
            return
        # skip while a fill's effect on the portfolio hasn't been resolved yet: in that window, funds
        # can be transiently understated (already reserved/spent for the filled order but not yet
        # credited back), which would otherwise read as a false portfolio drop and trigger a false
        # positive. Observed live: a single fill's update event sat unresolved for several minutes.
        if self.exchange_manager.exchange_personal_data.portfolio_manager.has_pending_portfolio_update_events():
            return
        now = self.exchange_manager.exchange.get_exchange_current_time()
        if (
            self._last_order_action_at is not None
            and now - self._last_order_action_at < self.DRAWDOWN_ORDER_CHURN_QUIET_SECONDS
        ):
            return
        base, quote = symbol_util.parse_symbol(self.symbol).base_and_quote()
        total_base = trading_api.get_portfolio_currency(self.exchange_manager, base).total
        total_quote = trading_api.get_portfolio_currency(self.exchange_manager, quote).total
        clamped_base, clamped_quote = self._clamp_to_budget(total_base, total_quote)
        portfolio_value = clamped_quote + clamped_base * reference_price
        if portfolio_value <= trading_constants.ZERO:
            return
        self._portfolio_value_high_water_mark = max(self._portfolio_value_high_water_mark, portfolio_value)
        if self._portfolio_value_high_water_mark <= trading_constants.ZERO:
            return
        drawdown_percent = (
            (self._portfolio_value_high_water_mark - portfolio_value)
            / self._portfolio_value_high_water_mark * trading_constants.ONE_HUNDRED
        )
        if drawdown_percent <= self.max_portfolio_drawdown_percent:
            # no breach on this read: any previously accumulating breach was transient, drop it
            self._drawdown_breach_first_seen_at = None
            return
        # a single instantaneous read can be transiently wrong (eg. local available-funds/open-orders
        # bookkeeping momentarily out of sync with the exchange during order replace bursts, with no
        # actual loss involved), so require the breach to persist for drawdown_confirmation_seconds of
        # continued checking before actually latching the breaker
        if self._drawdown_breach_first_seen_at is None:
            self._drawdown_breach_first_seen_at = now
        if now - self._drawdown_breach_first_seen_at < self.drawdown_confirmation_seconds:
            return
        # about to permanently halt a live-money bot: confirmed live that the locally-tracked total can
        # still read wrong here even after the churn-quiet window and confirmation delay above (exchange
        # balance push/local speculative bookkeeping can desync for minutes under heavy order replace
        # churn, self-correcting only on the next full REST resync). Bypass that local state entirely
        # and re-fetch balance straight from the exchange as a final ground-truth check before latching.
        # TraderSimulator (paper trading) can't make an authenticated balance call (no real API key),
        # so this confirmation step is only meaningful on a real exchange connection; on paper it falls
        # back to the already-read local values and is reported as such rather than claiming a
        # confirmation that didn't actually happen
        fresh_fetch_succeeded = True
        try:
            fresh_balance = await self.exchange_manager.exchange.get_balance()
            fresh_total_base = fresh_balance.get(base, {}).get("total", trading_constants.ZERO)
            fresh_total_quote = fresh_balance.get(quote, {}).get("total", trading_constants.ZERO)
        except Exception as err:
            fresh_fetch_succeeded = False
            self.logger.warning(f"Failed to fetch a confirmation balance before latching the drawdown breaker: {err}")
            fresh_total_base, fresh_total_quote = total_base, total_quote
        fresh_clamped_base, fresh_clamped_quote = self._clamp_to_budget(fresh_total_base, fresh_total_quote)
        fresh_portfolio_value = fresh_clamped_quote + fresh_clamped_base * reference_price
        self._portfolio_value_high_water_mark = max(self._portfolio_value_high_water_mark, fresh_portfolio_value)
        fresh_drawdown_percent = (
            (self._portfolio_value_high_water_mark - fresh_portfolio_value)
            / self._portfolio_value_high_water_mark * trading_constants.ONE_HUNDRED
        ) if self._portfolio_value_high_water_mark > trading_constants.ZERO else trading_constants.ZERO
        if fresh_drawdown_percent <= self.max_portfolio_drawdown_percent:
            self.logger.warning(
                f"Portfolio drawdown breaker: locally-tracked {self.symbol} value ({float(portfolio_value)}) "
                f"read a {float(drawdown_percent):.2f}% breach, but a fresh exchange balance fetch shows "
                f"{float(fresh_portfolio_value)} ({float(fresh_drawdown_percent):.2f}% below high water mark) "
                f"-- within limits. Treating the local reading as stale and not latching."
            )
            self._drawdown_breach_first_seen_at = None
            return
        self._drawdown_breaker_triggered = True
        confirmation_note = (
            "confirmed via a fresh exchange balance fetch" if fresh_fetch_succeeded
            else "fresh balance fetch unavailable (eg. paper trading has no real API key), "
                 "based on the locally-tracked reading"
        )
        error_details = (
            f"{self.symbol} portfolio value ({float(fresh_portfolio_value)}) dropped "
            f"{float(fresh_drawdown_percent):.2f}% below its recent high ({float(self._portfolio_value_high_water_mark)}), "
            f"beyond the configured {float(self.max_portfolio_drawdown_percent)}% limit, sustained for at "
            f"least {self.drawdown_confirmation_seconds}s ({confirmation_note}). "
            f"All quoting on both sides is now permanently stopped for this run: cancelling every "
            f"order and refusing to create new ones. This requires manual review before restarting."
        )
        self.logger.error(f"Portfolio drawdown circuit breaker triggered: {error_details}")
        await self.sent_once_critical_notification("Portfolio drawdown limit reached", error_details)

    def _is_fill_rate_breaker_active(self, side: trading_enums.TradeOrderSide) -> bool:
        cooldown_until = self._fill_rate_cooldown_until_by_side.get(side)
        if cooldown_until is None:
            return False
        if self.exchange_manager.exchange.get_exchange_current_time() >= cooldown_until:
            del self._fill_rate_cooldown_until_by_side[side]
            return False
        return True

    def _get_fill_rate_tracker(self, side: trading_enums.TradeOrderSide) -> typing.Optional[SideFillRateTracker]:
        return (
            self._buy_fill_rate_tracker if side == trading_enums.TradeOrderSide.BUY
            else self._sell_fill_rate_tracker
        )

    def _get_side_target_liquidity(self, side: trading_enums.TradeOrderSide) -> decimal.Decimal:
        # same "normal size" reference the book itself is configured with: used as the denominator to
        # decide whether a burst of fills on this side is abnormal, so no separate config is needed
        raw_total_liquidity = self.symbol_trading_config.get(self.trading_mode.TOTAL_LIQUIDITY_QUOTE_AMOUNT, 0) or 0
        if raw_total_liquidity:
            return decimal.Decimal(str(raw_total_liquidity))
        raw_order_quote_amount = self.symbol_trading_config.get(self.trading_mode.ORDER_QUOTE_AMOUNT, 0) or 0
        count_key = (
            self.trading_mode.BIDS_COUNT if side == trading_enums.TradeOrderSide.BUY
            else self.trading_mode.ASKS_COUNT
        )
        count = self.symbol_trading_config.get(count_key, 0) or 0
        return decimal.Decimal(str(raw_order_quote_amount)) * decimal.Decimal(str(count))

    def _register_fill_for_rate_breaker(
        self, side: trading_enums.TradeOrderSide, filled_quantity: decimal.Decimal, filled_price: decimal.Decimal
    ) -> None:
        tracker = self._get_fill_rate_tracker(side)
        if tracker is None or filled_quantity <= trading_constants.ZERO or filled_price <= trading_constants.ZERO:
            return
        current_time = self.exchange_manager.exchange.get_exchange_current_time()
        tracker.on_fill(filled_quantity * filled_price, current_time)
        target_liquidity = self._get_side_target_liquidity(side)
        if target_liquidity <= trading_constants.ZERO:
            return
        filled_in_window = tracker.get_filled_quote_value_in_window(current_time)
        if filled_in_window > target_liquidity * self.max_fill_rate_multiplier:
            already_active = self._fill_rate_cooldown_until_by_side.get(side, 0) > current_time
            self._fill_rate_cooldown_until_by_side[side] = current_time + self.fill_rate_cooldown_seconds
            if not already_active:
                self.logger.warning(
                    f"{self.symbol} fill-rate circuit breaker triggered on {side.value}: filled "
                    f"{filled_in_window} in the last {tracker.window_in_minutes} minutes, over "
                    f"{float(self.max_fill_rate_multiplier)}x the {target_liquidity} target liquidity. "
                    f"Pausing {side.value} quoting for "
                    f"{self.fill_rate_cooldown_seconds / common_constants.MINUTE_TO_SECONDS} minutes."
                )

    def _cap_ideal_orders_to_available_funds(
        self,
        orders: list[order_book_distribution.BookOrderData],
        available_base: decimal.Decimal,
        available_quote: decimal.Decimal,
    ) -> None:
        """
        Clips BookOrderData.amount in place, per side, so a side's orders (closest to price first,
        matching their existing order) never collectively require more than what's actually
        available: orders are kept at full size until the available budget for that side runs out,
        the order that would exceed it is shrunk to fit exactly, and anything further out is zeroed.
        Mutates `orders` (both list entries are BookOrderData instances shared with
        ideal_distribution.bids/asks) so this also takes effect wherever else that same
        ideal_distribution is used this cycle (e.g. _get_replace_full_book_plan).
        """
        for side, available in (
            (trading_enums.TradeOrderSide.BUY, available_quote),
            (trading_enums.TradeOrderSide.SELL, available_base),
        ):
            remaining = max(available, trading_constants.ZERO)
            for order in orders:
                if order.side != side:
                    continue
                cost = order.amount * order.price if side == trading_enums.TradeOrderSide.BUY else order.amount
                if cost <= remaining:
                    remaining -= cost
                elif remaining > trading_constants.ZERO:
                    order.amount = (
                        remaining / order.price if side == trading_enums.TradeOrderSide.BUY else remaining
                    )
                    remaining = trading_constants.ZERO
                else:
                    order.amount = trading_constants.ZERO

    def _apply_pending_relist(
        self, order_actions_plan: OrdersUpdatePlan, reference_price: decimal.Decimal, symbol_market: dict,
        available_base: decimal.Decimal,
    ) -> None:
        if self._pending_relist_base_amount <= trading_constants.ZERO:
            return
        create_sell_actions = [
            action for action in order_actions_plan.order_actions
            if isinstance(action, CreateOrderAction) and action.order_data.side == trading_enums.TradeOrderSide.SELL
        ]
        total_sell_create_amount = sum(
            (action.order_data.quantity for action in create_sell_actions), trading_constants.ZERO
        )
        if total_sell_create_amount >= self._pending_relist_base_amount:
            # this cycle's normal recompute already covers the recent buy fill(s)
            self._pending_relist_base_amount = trading_constants.ZERO
            return
        shortfall = self._pending_relist_base_amount - total_sell_create_amount
        # clamp to what's actually free right now: _pending_relist_base_amount is the raw filled
        # quantity from order_filled_callback, unrelated to available_base's fee-reservation safety
        # margin. Confirmed live: relisting the exact just-bought amount verbatim can exceed what the
        # exchange will actually let a sell order reserve, failing every cycle indefinitely since nothing
        # here previously re-checked against real available funds before applying it
        free_for_relist = max(available_base - total_sell_create_amount, trading_constants.ZERO)
        if shortfall > free_for_relist:
            self.logger.debug(
                f"Guaranteed relist: capping shortfall from {shortfall} to {free_for_relist} "
                f"{self.symbol} -- not enough available base to relist the full amount right now."
            )
            shortfall = free_for_relist
        if shortfall <= trading_constants.ZERO:
            # nothing free to relist with yet (eg. it's all locked in other open orders): try again
            # next cycle instead of dropping the guarantee
            return
        if create_sell_actions:
            closest = min(create_sell_actions, key=lambda action: action.order_data.price)
            closest.order_data.quantity += shortfall
        else:
            relist_price = trading_personal_data.decimal_adapt_price(
                symbol_market, reference_price * (trading_constants.ONE + self.order_book_distribution.min_spread)
            )
            order_actions_plan.order_actions.append(
                CreateOrderAction(OrderData(trading_enums.TradeOrderSide.SELL, shortfall, relist_price, self.symbol))
            )
        self.logger.info(
            f"Guaranteed relist: bumping/adding an ask by {shortfall} {self.symbol} to cover recent buy "
            f"fill(s) not yet reflected in the book."
        )
        # if the cap above reduced shortfall below what was actually owed, keep the remainder pending
        # instead of dropping the guarantee -- it'll be retried (and hopefully fully covered) once more
        # base frees up on a later cycle
        self._pending_relist_base_amount = max(
            self._pending_relist_base_amount - total_sell_create_amount - shortfall, trading_constants.ZERO
        )

    def allocate_entry_ids_for_sell(self, quantity: decimal.Decimal) -> list:
        """
        Pop up to `quantity` (base currency) worth of unmatched buy fills from the FIFO queue.
        Returns [(buy_order_id, consumed_qty), ...] to tag the just-recorded sell trade with, so PnL
        history can pair this exit against its cost-basis entries (see tag_sell_trade_with_fifo_entry).
        Returns a partial (or empty) list when there isn't enough unmatched buy quantity available.
        """
        consumed = []
        remaining = quantity
        while remaining > trading_constants.ZERO and self._unmatched_buy_entries:
            entry_order_id, entry_qty = self._unmatched_buy_entries.popleft()
            take = min(entry_qty, remaining)
            consumed.append((entry_order_id, take))
            remaining -= take
            leftover = entry_qty - take
            if leftover > trading_constants.ZERO:
                self._unmatched_buy_entries.appendleft((entry_order_id, leftover))
        return consumed

    def register_own_buy_order(self, order_id: str) -> None:
        self._own_buy_order_ids.add(order_id)

    def register_own_sell_order(self, order_id: str) -> None:
        self._own_sell_order_ids.add(order_id)

    def record_sell_creation_allocation(self, order_id: str, allocations: list) -> None:
        if allocations:
            self._sell_creation_allocations[order_id] = allocations

    def return_unmatched_buy_entries(self, allocations: list) -> None:
        for entry in reversed(allocations):
            self._unmatched_buy_entries.appendleft(entry)

    def forget_own_order(self, order_id: str) -> bool:
        # called when an order this bot created is cancelled without filling: it will never produce
        # a fill/trade, so stop tracking it as a future PnL-matching candidate (no-op if untracked)
        was_tracked = order_id in self._own_buy_order_ids or order_id in self._own_sell_order_ids
        self._own_buy_order_ids.discard(order_id)
        self._own_sell_order_ids.discard(order_id)
        # a cancelled-before-fill sell never produces a trade to top up: return its creation-time
        # allocation (if any) to the FIFO so those buy fills remain available for the next sell
        creation_allocations = self._sell_creation_allocations.pop(order_id, None)
        if creation_allocations:
            self.return_unmatched_buy_entries(creation_allocations)
            was_tracked = True
        return was_tracked

    def register_buy_fill_for_pnl_matching(self, order_id: str, filled_quantity: decimal.Decimal) -> None:
        if order_id in self._registered_buy_fill_order_ids:
            # the same FILLED notification can be delivered more than once: only register it once
            return
        if order_id not in self._own_buy_order_ids:
            # not an order this bot created (e.g. manually placed on the same account): ignore it
            return
        self._own_buy_order_ids.discard(order_id)
        if filled_quantity > trading_constants.ZERO:
            self._unmatched_buy_entries.append((order_id, filled_quantity))
            self._registered_buy_fill_order_ids.add(order_id)

    def tag_sell_trade_with_fifo_entry(self, trade_dict: dict) -> None:
        # called once a sell trade is actually recorded (_trade_notification_callback), to top up
        # whatever was already tagged onto the order at creation time (see create_order) with any
        # additional buys that filled between this sell's creation and its own fill (e.g. DCA'd into).
        # The creation-time portion is already on the trade (copied from the order at trade-creation
        # time): only the shortfall, if any, needs tagging here.
        order_id = trade_dict[trading_enums.ExchangeConstantsOrderColumns.ORDER_ID.value]
        if order_id not in self._own_sell_order_ids:
            # not an order this bot created (e.g. manually placed on the same account): ignore it
            return
        self._own_sell_order_ids.discard(order_id)
        filled_quantity = decimal.Decimal(str(trade_dict[trading_enums.ExchangeConstantsOrderColumns.AMOUNT.value]))
        already_allocated = sum(
            (qty for _, qty in self._sell_creation_allocations.pop(order_id, [])),
            trading_constants.ZERO
        )
        remaining_quantity = filled_quantity - already_allocated
        if remaining_quantity <= trading_constants.ZERO:
            return
        entry_allocations = self.allocate_entry_ids_for_sell(remaining_quantity)
        if not entry_allocations:
            return
        for trade in self.exchange_manager.exchange_personal_data.trades_manager.get_trades(
            origin_order_id=order_id
        ):
            if trade.associated_entry_ids is None:
                trade.associated_entry_ids = []
            for entry_order_id, _ in entry_allocations:
                if entry_order_id not in trade.associated_entry_ids:
                    trade.associated_entry_ids.append(entry_order_id)

    def reconcile_missed_fills(self) -> bool:
        """
        Safety net for a known core race on rapid fills (observed as "Order has already been
        cleared" errors from duplicate/overlapping fill-state processing): when that race wins, our
        OrdersChannel/TradesChannel consumers can end up never notified of a fill that nonetheless
        went through and got recorded as a Trade. Without this, that order stays stuck in
        _own_buy_order_ids/_own_sell_order_ids forever and its fill never contributes to PnL
        matching. Cheap to run often: only inspects orders this producer is already tracking.
        """
        trades_manager = self.exchange_manager.exchange_personal_data.trades_manager
        reconciled = False
        for order_id in list(self._own_buy_order_ids):
            trades = trades_manager.get_trades(origin_order_id=order_id)
            if not trades:
                continue
            filled_quantity = sum((trade.executed_quantity for trade in trades), trading_constants.ZERO)
            self.register_buy_fill_for_pnl_matching(order_id, filled_quantity)
            reconciled = True
        for order_id in list(self._own_sell_order_ids):
            trades = trades_manager.get_trades(origin_order_id=order_id)
            if not trades:
                continue
            filled_quantity = sum((trade.executed_quantity for trade in trades), trading_constants.ZERO)
            self.tag_sell_trade_with_fifo_entry({
                trading_enums.ExchangeConstantsOrderColumns.ORDER_ID.value: order_id,
                trading_enums.ExchangeConstantsOrderColumns.AMOUNT.value: filled_quantity,
            })
            reconciled = True
        return reconciled

    @property
    def _pnl_matching_state_table_name(self) -> str:
        # namespaced by exchange + symbol: several market making instances could share the same
        # bot_id's run database (one file), and this must not collide with core's own tables in it
        return f"market_making_pnl_matching_state_{self.exchange_manager.exchange_name}_{self.symbol}".replace(
            "/", "_"
        )

    def _get_pnl_matching_state_db(self):
        # returns None (persistence silently skipped) when there is no bot_id yet, no run database
        # registered for it (ex: some test/script contexts), or storage is disabled (ex: backtesting)
        bot_id = self.trading_mode.bot_id
        if not bot_id:
            return None
        provider = commons_databases.RunDatabasesProvider.instance()
        if not provider.has_bot_id(bot_id):
            return None
        run_db = provider.get_run_db(bot_id)
        if not run_db.enable_storage:
            return None
        return run_db

    async def save_pnl_matching_state(self) -> None:
        """
        Persist the FIFO PnL-matching state (unmatched buy entries + own order id tracking) so it
        survives a bot restart, instead of silently resetting (which would stop new sells from
        matching against buys that filled in a previous run). Known limitation: on reload, this
        state is trusted as-is and not reconciled against actual exchange/portfolio activity that
        may have happened while this bot instance was not running.
        """
        if not self._pnl_state_loaded:
            # load_pnl_matching_state() hasn't run yet: saving now would overwrite the real
            # persisted data with this producer's still-empty freshly-constructed state (this
            # actually happens on every startup: the exchange replays historical trades through
            # the same TradesChannel _trade_notification_callback listens on before our own
            # start() gets to call load_pnl_matching_state())
            return
        run_db = self._get_pnl_matching_state_db()
        if run_db is None:
            return
        row = {
            "unmatched_buy_entries": [
                [order_id, str(qty)] for order_id, qty in self._unmatched_buy_entries
            ],
            "own_buy_order_ids": list(self._own_buy_order_ids),
            "own_sell_order_ids": list(self._own_sell_order_ids),
            "registered_buy_fill_order_ids": list(self._registered_buy_fill_order_ids),
            "sell_creation_allocations": {
                order_id: [[entry_order_id, str(qty)] for entry_order_id, qty in allocations]
                for order_id, allocations in self._sell_creation_allocations.items()
            },
        }
        try:
            await run_db.replace_all(self._pnl_matching_state_table_name, [row])
            await run_db.flush()
        except Exception as err:
            # never let a persistence hiccup interrupt live order handling
            self.logger.exception(err, True, f"Failed to save PnL-matching state: {err}")

    async def load_pnl_matching_state(self) -> None:
        run_db = self._get_pnl_matching_state_db()
        if run_db is None:
            self._pnl_state_loaded = True
            return
        try:
            rows = await run_db.all(self._pnl_matching_state_table_name)
        except Exception as err:
            self.logger.exception(err, True, f"Failed to load PnL-matching state: {err}")
            self._pnl_state_loaded = True
            return
        if not rows:
            self._pnl_state_loaded = True
            return
        row = rows[-1]
        self._unmatched_buy_entries = collections.deque(
            (order_id, decimal.Decimal(qty))
            for order_id, qty in row.get("unmatched_buy_entries", [])
        )
        self._own_buy_order_ids = set(row.get("own_buy_order_ids", []))
        self._own_sell_order_ids = set(row.get("own_sell_order_ids", []))
        self._registered_buy_fill_order_ids = set(row.get("registered_buy_fill_order_ids", []))
        self._sell_creation_allocations = {
            order_id: [(entry_order_id, decimal.Decimal(qty)) for entry_order_id, qty in allocations]
            for order_id, allocations in row.get("sell_creation_allocations", {}).items()
        }
        self.logger.info(
            f"Restored PnL-matching state for {self.symbol}: "
            f"{len(self._unmatched_buy_entries)} unmatched buy entr(y/ies), "
            f"{len(self._own_buy_order_ids)} pending own buy order(s), "
            f"{len(self._own_sell_order_ids)} pending own sell order(s)"
        )
        self._pnl_state_loaded = True

    def _protection_state_table_name(self) -> str:
        return f"market_making_protection_state_{self.exchange_manager.exchange_name}_{self.symbol}".replace(
            "/", "_"
        )

    async def save_protection_state(self) -> None:
        """
        Persist the drawdown breaker latch + high water mark, fill-rate breaker cooldowns, pending
        post-buy relist amount, and round-trip guard's last fill prices, so they survive a bot restart
        instead of silently resetting. Confirmed live as a real gap: a latched drawdown breaker's whole
        purpose is a permanent halt pending manual review, but it was being silently cleared by any
        restart, including ones unrelated to the breaker itself (eg. deploying a different fix).
        """
        if not self._protection_state_loaded:
            # same startup-ordering hazard as save_pnl_matching_state(): saving before load has run
            # would overwrite real persisted data with this producer's freshly-constructed defaults
            return
        run_db = self._get_pnl_matching_state_db()
        if run_db is None:
            return
        row = {
            "drawdown_breaker_triggered": self._drawdown_breaker_triggered,
            "portfolio_value_high_water_mark": str(self._portfolio_value_high_water_mark),
            "fill_rate_cooldown_until_by_side": {
                side.value: cooldown_until
                for side, cooldown_until in self._fill_rate_cooldown_until_by_side.items()
            },
            "pending_relist_base_amount": str(self._pending_relist_base_amount),
            "last_fill_price_by_side": {
                side.value: [str(price), fill_time]
                for side, (price, fill_time) in self._last_fill_price_by_side.items()
            },
        }
        try:
            await run_db.replace_all(self._protection_state_table_name(), [row])
            await run_db.flush()
        except Exception as err:
            # never let a persistence hiccup interrupt live order handling
            self.logger.exception(err, True, f"Failed to save protection state: {err}")

    async def load_protection_state(self) -> None:
        run_db = self._get_pnl_matching_state_db()
        if run_db is None:
            self._protection_state_loaded = True
            return
        try:
            rows = await run_db.all(self._protection_state_table_name())
        except Exception as err:
            self.logger.exception(err, True, f"Failed to load protection state: {err}")
            self._protection_state_loaded = True
            return
        if not rows:
            self._protection_state_loaded = True
            return
        row = rows[-1]
        self._drawdown_breaker_triggered = row.get("drawdown_breaker_triggered", False)
        hwm = row.get("portfolio_value_high_water_mark")
        if hwm is not None:
            self._portfolio_value_high_water_mark = decimal.Decimal(hwm)
        self._fill_rate_cooldown_until_by_side = {
            trading_enums.TradeOrderSide(side): cooldown_until
            for side, cooldown_until in row.get("fill_rate_cooldown_until_by_side", {}).items()
        }
        pending_relist = row.get("pending_relist_base_amount")
        if pending_relist is not None:
            self._pending_relist_base_amount = decimal.Decimal(pending_relist)
        self._last_fill_price_by_side = {
            trading_enums.TradeOrderSide(side): (decimal.Decimal(price), fill_time)
            for side, (price, fill_time) in row.get("last_fill_price_by_side", {}).items()
        }
        if self._drawdown_breaker_triggered:
            self.logger.warning(
                f"Restored a LATCHED portfolio drawdown breaker for {self.symbol} from a previous run: "
                f"quoting remains permanently stopped pending manual review, unchanged by this restart."
            )
        else:
            self.logger.debug(
                f"Restored protection state for {self.symbol}: high water mark="
                f"{float(self._portfolio_value_high_water_mark)}, "
                f"{len(self._fill_rate_cooldown_until_by_side)} active fill-rate cooldown(s)"
            )
        self._protection_state_loaded = True

    def _clamp_to_budget(self, base: decimal.Decimal, quote: decimal.Decimal) -> (decimal.Decimal, decimal.Decimal):
        clamped_base = min(base, self.max_base_budget) if self.max_base_budget > trading_constants.ZERO else base
        clamped_quote = min(quote, self.max_quote_budget) if self.max_quote_budget > trading_constants.ZERO else quote
        return clamped_base, clamped_quote

    # confirmed live on safetrade: creating an order that uses 100% of reported "available" base
    # fails with insufficient_balance / PortfolioNegativeValueError, because the exchange actually
    # reserves quantity * (1 + fee_rate) of base for a sell order (observed exactly the configured
    # 0.1% maker/taker fee as the shortfall), not just quantity -- "available" doesn't account for
    # that reservation overhead. Repeats every cycle once available is reduced to a small leftover
    # sliver (eg. after a guaranteed relist), spamming failed order-creation calls indefinitely since
    # nothing here ever corrects for it. A flat safety margin comfortably covers this (and any
    # similar fee-reservation quirk on other exchanges) without materially affecting sizing.
    _AVAILABLE_FUNDS_SAFETY_MARGIN = decimal.Decimal("0.995")

    def _get_available_funds(self) -> (decimal.Decimal, decimal.Decimal):
        base, quote = symbol_util.parse_symbol(self.symbol).base_and_quote()
        return (
            trading_api.get_portfolio_currency(self.exchange_manager, base).available
            * self._AVAILABLE_FUNDS_SAFETY_MARGIN,
            trading_api.get_portfolio_currency(self.exchange_manager, quote).available
            * self._AVAILABLE_FUNDS_SAFETY_MARGIN
        )

    def _get_all_theoretically_available_funds(self, open_orders: list) -> (decimal.Decimal, decimal.Decimal):
        technically_available_base, technically_available_quote = self._get_available_funds()
        for order in open_orders:
            # order.filled_quantity is not handled in simulator
            filled_quantity = trading_constants.ZERO if self.exchange_manager.trader.simulate else order.filled_quantity
            if order.side == trading_enums.TradeOrderSide.BUY:
                initial_cost = order.origin_quantity * order.origin_price
                filled_cost = filled_quantity * order.filled_price
                technically_available_quote += initial_cost - filled_cost
            elif order.side == trading_enums.TradeOrderSide.SELL:
                technically_available_base += order.origin_quantity - filled_quantity
        return technically_available_base, technically_available_quote

    def get_market_making_orders(self) -> list[trading_personal_data.Order]:
        return [
            order
            for order in self.exchange_manager.exchange_personal_data.orders_manager.get_open_orders(
                symbol=self.symbol
            )
            # exclude market and stop orders
            if isinstance(order, (trading_personal_data.BuyLimitOrder, trading_personal_data.SellLimitOrder))
        ]

    def _is_missing_open_orders(
        self, sided_orders: list[trading_personal_data.Order], side: trading_enums.TradeOrderSide
    ) -> bool:
        if not sided_orders:
            # no orders on this side: orders are missing
            return True
        if (last_target_orders_count := (
            self.last_target_buy_orders_count
            if side == trading_enums.TradeOrderSide.BUY
            else self.last_target_sell_orders_count
        )) and (len(sided_orders) < last_target_orders_count) and not self._is_previous_plan_still_processing():
            self.logger.info(
                f"Missing {last_target_orders_count - len(sided_orders)} {self.symbol} {side.value} "
                f"orders [{self.exchange_manager.exchange_name}], last target count: {last_target_orders_count}"
            )
            # at least one order is missing compared to the last check
            return True
        return False

    async def on_new_reference_price(self, reference_price: decimal.Decimal) -> bool:
        trigger = False
        open_orders = self.get_market_making_orders()
        buy_orders = [
            order
            for order in open_orders
            if order.side == trading_enums.TradeOrderSide.BUY
        ]
        if self._is_missing_open_orders(buy_orders, trading_enums.TradeOrderSide.BUY):
            trigger = True
        else:
            max_buy_price = max(order.origin_price for order in buy_orders)
            if max_buy_price > reference_price:
                trigger = True
        sell_orders = [
            order
            for order in open_orders
            if order.side == trading_enums.TradeOrderSide.SELL
        ]
        if self._is_missing_open_orders(sell_orders, trading_enums.TradeOrderSide.SELL):
            trigger = True
        else:
            min_sell_price = min(order.origin_price for order in sell_orders)
            if min_sell_price < reference_price:
                trigger = True
        return trigger

    async def _on_reference_price_update(self):
        if self.min_refresh_interval_seconds > 0:
            now = self.exchange_manager.exchange.get_exchange_current_time()
            if now - self._last_price_refresh_at < self.min_refresh_interval_seconds:
                return
        trigger = False
        if reference_price := await self._get_reference_price():
            trigger = await self.on_new_reference_price(reference_price)
        if trigger:
            self._last_price_refresh_at = self.exchange_manager.exchange.get_exchange_current_time()
            await self._ensure_market_making_orders(f"reference price update: {float(reference_price)}")

    async def order_filled_callback(self, order: dict):
        self.logger.info(
            f"Triggering {self.symbol} [{self.exchange_manager.exchange_name}] order update an order got filled: "
            f"{order}"
        )
        order_id = order[trading_enums.ExchangeConstantsOrderColumns.ID.value]
        side = order[trading_enums.ExchangeConstantsOrderColumns.SIDE.value]
        filled_quantity = decimal.Decimal(str(order[trading_enums.ExchangeConstantsOrderColumns.FILLED.value]))
        filled_price = decimal.Decimal(str(order.get(trading_enums.ExchangeConstantsOrderColumns.PRICE.value) or 0))
        fill_side = (
            trading_enums.TradeOrderSide.BUY if side == trading_enums.TradeOrderSide.BUY.value
            else trading_enums.TradeOrderSide.SELL
        )
        # feed all 3 protections regardless of whether this order was created by this bot: a sweep by
        # another actor (manually placed orders, another bot on the same account) is exactly the kind
        # of abnormal activity these are meant to catch
        self._register_fill_for_rate_breaker(fill_side, filled_quantity, filled_price)
        self._record_fill_for_round_trip_guard(fill_side, filled_price)
        if side == trading_enums.TradeOrderSide.BUY.value:
            # register_buy_fill_for_pnl_matching itself ignores order_ids this bot didn't create
            # (e.g. manually placed orders on the same account): not gated here since the framework's
            # is_from_bot flag isn't a reliable per-order "did our own strategy create this" signal
            # (it defaults to True for any order update once the bot is running, regardless of origin)
            self.register_buy_fill_for_pnl_matching(order_id, filled_quantity)
            await self.save_pnl_matching_state()
            # guaranteed post-buy relist: this amount must be (at least) covered by an ask before the
            # next cycle's plan is scheduled, however that plan ends up being computed
            self._pending_relist_base_amount += filled_quantity
        # sell fills are FIFO-tagged separately, once the trade is recorded (_trade_notification_callback
        # / tag_sell_trade_with_fifo_entry) rather than here on the order-level fill notification
        await self._ensure_market_making_orders(
            f"filled {order[trading_enums.ExchangeConstantsOrderColumns.SIDE.value]} order",
            fill_replace=True,
        )

    async def order_cancelled_callback(self, order: dict):
        self.logger.info(
            f"Triggering {self.symbol} [{self.exchange_manager.exchange_name}] order update: an order was "
            f"canceled outside of this bot's own actions: {order}"
        )
        # same as fill_replace: only replace the missing order, don't trigger a full book rebalance
        await self._ensure_market_making_orders(
            f"externally canceled {order[trading_enums.ExchangeConstantsOrderColumns.SIDE.value]} order",
            fill_replace=True,
        )

    async def _mark_price_callback(
        self, exchange: str, exchange_id: str, cryptocurrency: str, symbol: str, mark_price
    ):
        """
        Called on a price update from an exchange that is different from the current one
        :param exchange: name of the exchange
        :param exchange_id: id of the exchange
        :param cryptocurrency: related cryptocurrency
        :param symbol: related symbol
        :param mark_price: updated mark price
        :return: None
        """
        await self._on_reference_price_update()

    async def _register_pair_requirement_on_reference_exchanges(self):
        local_exchange_name = self.exchange_manager.exchange_name
        for exchange_id in trading_api.get_all_exchange_ids_with_same_matrix_id(
            local_exchange_name, self.exchange_manager.id
        ):
            exchange_manager = trading_api.get_exchange_manager_from_exchange_id(exchange_id)
            if exchange_manager.trading_modes and exchange_manager is not self.exchange_manager:
                await self.sent_once_critical_notification(
                    "Configuration issue",
                    f"Multiple simultaneous trading exchanges is not supported on {self.trading_mode.get_name()}"
                )
            other_exchange_key = self.trading_mode.LOCAL_EXCHANGE_PRICE if (
                self.trading_mode.LOCAL_EXCHANGE_PRICE == self.reference_price.exchange
                and local_exchange_name == exchange_manager.exchange_name
            ) else exchange_manager.exchange_name
            if other_exchange_key != self.reference_price.exchange:
                continue
            if exchange_id not in self.subscribed_requirements_exchange_ids:
                await self._subscribe_to_exchange_mark_price(exchange_id, exchange_manager)
                self.subscribed_requirements_exchange_ids.add(exchange_id)
    
    def _is_registered_on_all_reference_exchanges(self) -> bool:
        return len(self.subscribed_requirements_exchange_ids) == 1

    async def _subscribe_to_exchange_mark_price(self, exchange_id: str, exchange_manager):
        if not self.already_subscribed_to_channel(
            exchange_id, trading_constants.MARK_PRICE_CHANNEL, self._mark_price_callback, symbol=self.trading_mode.symbol
        ):
            await exchanges_channel.get_chan(trading_constants.MARK_PRICE_CHANNEL, exchange_id).new_consumer(
                callback=self._mark_price_callback,
                symbol=self.trading_mode.symbol
            )
            self.logger.info(
                f"{self.trading_mode.get_name()} for {self.trading_mode.symbol} on {self.exchange_name}  "
                f"subscribed to {exchange_manager.exchange_name} price data feed."
            )

    def already_subscribed_to_channel(
        self, exchange_id: str, channel: str, callback: typing.Callable, **filter_kwargs
    ) -> bool:
        chan = exchanges_channel.get_chan(channel, exchange_id)
        consumers = chan.get_consumer_from_filters(filter_kwargs)
        return any(consumer.callback == callback for consumer in consumers)

    async def _register_on_reference_exchanges_if_required(self) -> bool:
        """
        Returns True if all reference exchanges have already been registered
        """
        if self._is_registered_on_all_reference_exchanges():
            return True
        self.logger.debug(
            f"Not all reference exchanges are registered for {self.symbol}. Skipping trigger for {self.symbol}"
        )
        await self._register_pair_requirement_on_reference_exchanges()
        return self._is_registered_on_all_reference_exchanges()

    async def _get_reference_price(self) -> decimal.Decimal:
        if not await self._register_on_reference_exchanges_if_required():
            return trading_constants.ZERO
        local_exchange_name = self.exchange_manager.exchange_name
        price = trading_constants.ZERO
        for exchange_id in trading_api.get_all_exchange_ids_with_same_matrix_id(
            local_exchange_name, self.exchange_manager.id
        ):
            exchange_manager = trading_api.get_exchange_manager_from_exchange_id(exchange_id)
            try:
                price, updated = trading_personal_data.get_potentially_outdated_price(
                    exchange_manager, self.reference_price.pair
                )
                if not updated:
                    self.logger.warning(
                        f"{exchange_manager.exchange_name} mark price: {price} is outdated for {self.symbol}. "
                        f"Using it anyway"
                    )
            except KeyError:
                method = self.logger.info if self.is_first_execution else (
                    self.logger.error if (
                        self.exchange_manager.exchange.get_exchange_current_time() - self._started_at
                        > self.REFERENCE_PRICE_INIT_DELAY
                    )
                    else self.logger.warning
                )
                method(
                    f"No {exchange_manager.exchange_name} exchange symbol data for {self.symbol}, "
                    f"it's probably initializing"
                )
        # Fallback: price matrix not yet seeded (fresh start before WS ticker arrives).
        # Fetch directly from REST so the initial trigger uses a real price.
        if price < decimal.Decimal('1e-6'):
            try:
                client = self.exchange_manager.exchange.connector.client
                ticker = await client.fetch_ticker(self.symbol)
                last = ticker.get('last') or ticker.get('close')
                if last:
                    price = decimal.Decimal(str(last))
            except Exception:
                pass
        if self._reference_price_smoother is not None and price > trading_constants.ZERO:
            price = self._reference_price_smoother.on_new_price(
                price, self.exchange_manager.exchange.get_exchange_current_time()
            )
        return price
