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
import decimal
import contextlib
import mock
import os
import pytest
import types


import async_channel.util as channel_util
import octobot_commons.constants as commons_constants
import octobot_commons.asyncio_tools as asyncio_tools
import octobot_commons.tests.test_config as test_config
import octobot_tentacles_manager.api as tentacles_manager_api
import octobot_backtesting.api as backtesting_api
import octobot_trading.api as trading_api
import octobot_trading.exchange_channel as exchanges_channel
import octobot_trading.enums as trading_enums
import octobot_trading.exchanges as exchanges
import tentacles.Trading.Mode.market_making_trading_mode.market_making_trading as market_making_trading
import tentacles.Trading.Mode.market_making_trading_mode.order_book_distribution as order_book_distribution

import tests.test_utils.config as test_utils_config
import tests.test_utils.test_exchanges as test_exchanges
import tests.test_utils.trading_modes as test_trading_modes

# All test coroutines will be treated as marked.
pytestmark = pytest.mark.asyncio

# binance symbol market extract
SYMBOL_MARKET = {
    'id': 'BTCUSDT', 'lowercaseId': 'btcusdt', 'symbol': 'BTC/USDT', 'base': 'BTC', 'quote': 'USDT',
    'settle': None, 'baseId': 'BTC', 'quoteId': 'USDT', 'settleId': None, 'type': 'spot', 'spot': True,
    'margin': True, 'swap': False, 'future': False, 'option': False, 'index': None, 'active': True,
    'contract': False, 'linear': None, 'inverse': None, 'subType': None, 'taker': 0.001, 'maker': 0.001,
    'contractSize': None, 'expiry': None, 'expiryDatetime': None, 'strike': None, 'optionType': None,
    'precision': {'amount': 5, 'price': 2, 'cost': None, 'base': 1e-08, 'quote': 1e-08},
    'limits': {
        'leverage': {'min': None, 'max': None},
        'amount': {'min': 1e-05, 'max': 9000.0},
        'price': {'min': 0.01, 'max': 1000000.0},
        'cost': {'min': 5.0, 'max': 9000000.0},
        'market': {'min': 0.0, 'max': 107.1489592}
    }, 'created': None,
    'percentage': True, 'feeSide': 'get', 'tierBased': False
}

def _get_mm_config():
    return {
      "asks_count": 5,
      "bids_count": 5,
      # kept small enough that every rung stays within order_book_distribution's
      # TARGET_CUMULATED_VOLUME_PERCENT (0.5%) market-depth check band
      "min_spread": 0.1,
      "max_spread": 1,
      "reference_exchange": "local",
    }


async def _init_trading_mode(config, exchange_manager, symbol):
    mode = market_making_trading.MarketMakingTradingMode(config, exchange_manager)
    mode.symbol = None if mode.get_is_symbol_wildcard() else symbol
    mode.trading_config = _get_mm_config()
    await mode.initialize(trading_config=mode.trading_config)
    # add mode to exchange manager so that it can be stopped and freed from memory
    exchange_manager.trading_modes.append(mode)
    test_trading_modes.set_ready_to_start(mode.producers[0])
    return mode, mode.producers[0]


@contextlib.asynccontextmanager
async def _get_tools(symbol, additional_portfolio={}):
    tentacles_manager_api.reload_tentacle_info()
    exchange_manager = None
    try:
        config = test_config.load_test_config()
        config[commons_constants.CONFIG_SIMULATOR][commons_constants.CONFIG_STARTING_PORTFOLIO]["USDT"] = 1000
        config[commons_constants.CONFIG_SIMULATOR][commons_constants.CONFIG_STARTING_PORTFOLIO][
            "BTC"] = 10
        config[commons_constants.CONFIG_SIMULATOR][commons_constants.CONFIG_STARTING_PORTFOLIO].update(additional_portfolio)
        exchange_manager = test_exchanges.get_test_exchange_manager(config, "binance")
        exchange_manager.tentacles_setup_config = test_utils_config.load_test_tentacles_config()

        # use backtesting not to spam exchanges apis
        exchange_manager.is_simulated = True
        exchange_manager.is_backtesting = True
        exchange_manager.use_cached_markets = False
        backtesting = await backtesting_api.initialize_backtesting(
            config,
            exchange_ids=[exchange_manager.id],
            matrix_id=None,
            data_files=[
                os.path.join(test_config.TEST_CONFIG_FOLDER, "AbstractExchangeHistoryCollector_1586017993.616272.data")])
        exchange_manager.exchange = exchanges.ExchangeSimulator(exchange_manager.config,
                                                                exchange_manager,
                                                                backtesting)
        await exchange_manager.exchange.initialize()
        for exchange_channel_class_type in [exchanges_channel.ExchangeChannel, exchanges_channel.TimeFrameExchangeChannel]:
            await channel_util.create_all_subclasses_channel(exchange_channel_class_type, exchanges_channel.set_chan,
                                                             exchange_manager=exchange_manager)

        trader = exchanges.TraderSimulator(config, exchange_manager)
        await trader.initialize()

        # set BTC/USDT price at 1000 USDT
        if symbol not in exchange_manager.client_symbols:
            exchange_manager.client_symbols.append(symbol)
        trading_api.force_set_mark_price(exchange_manager, symbol, 1000)

        mode, producer = await _init_trading_mode(config, exchange_manager, symbol)

        yield producer, mode.get_trading_mode_consumers()[0], exchange_manager
    finally:
        if exchange_manager:
            await _stop(exchange_manager)


async def _stop(exchange_manager):
    for importer in backtesting_api.get_importers(exchange_manager.exchange.backtesting):
        await backtesting_api.stop_importer(importer)
    await exchange_manager.exchange.backtesting.stop()
    await exchange_manager.stop()


async def test_handle_market_making_orders_from_no_orders():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        origin_submit_trading_evaluation = producer.submit_trading_evaluation
        with mock.patch.object(
            producer, "submit_trading_evaluation", mock.AsyncMock(side_effect=origin_submit_trading_evaluation)
        ) as submit_trading_evaluation_mock, mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ) as _get_reference_price_mock, mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ) as _get_daily_volume_mock:
            trigger_source = "ref_price"
            # 1. full replace as no order exist
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, False) is True
            _get_reference_price_mock.assert_called_once()
            _get_daily_volume_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_called_once()
            assert submit_trading_evaluation_mock.mock_calls[0].kwargs["symbol"] == symbol
            data = submit_trading_evaluation_mock.mock_calls[0].kwargs["data"]
            assert data[market_making_trading.MarketMakingTradingModeConsumer.CURRENT_PRICE_KEY] == price
            assert data[market_making_trading.MarketMakingTradingModeConsumer.SYMBOL_MARKET_KEY] == SYMBOL_MARKET
            order_plan: market_making_trading.OrdersUpdatePlan = data[market_making_trading.MarketMakingTradingModeConsumer.ORDER_ACTIONS_PLAN_KEY]
            assert isinstance(order_plan, market_making_trading.OrdersUpdatePlan)
            assert len(order_plan.order_actions) == 10
            buy_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.BUY
            ]
            sell_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.SELL
            ]
            assert len(buy_actions) == len(sell_actions) == 5
            assert order_plan.cancelled == False
            assert order_plan.cancellable == False # full replace is not cancellable
            assert not order_plan.processed.is_set()
            assert order_plan.trigger_source == trigger_source

            # wait for orders to be created
            for _ in range(len(order_plan.order_actions)):
                await asyncio_tools.wait_asyncio_next_cycle()

            # ensure orders are properly created
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            assert len(open_orders) == 10
            assert sorted([f"{o.origin_price}{o.side.value}" for o in open_orders]) == sorted([
                f"{a.order_data.price}{a.order_data.side.value}" for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
            ])
            _get_reference_price_mock.reset_mock()
            submit_trading_evaluation_mock.reset_mock()
            _get_daily_volume_mock.reset_mock()

            # 2. receive an update but orders are already in place: nothing to do
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, False) is True
            _get_reference_price_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_not_called()
            _get_reference_price_mock.reset_mock()
            _get_daily_volume_mock.reset_mock()

            # 3. receive an update, orders are already in place but force_full_refresh is True: refresh orders
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, True) is True
            _get_reference_price_mock.assert_called_once()
            _get_daily_volume_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_called_once()
            assert submit_trading_evaluation_mock.mock_calls[0].kwargs["symbol"] == symbol
            data = submit_trading_evaluation_mock.mock_calls[0].kwargs["data"]
            order_plan: market_making_trading.OrdersUpdatePlan = data[market_making_trading.MarketMakingTradingModeConsumer.ORDER_ACTIONS_PLAN_KEY]
            assert isinstance(order_plan, market_making_trading.OrdersUpdatePlan)
            assert len(order_plan.order_actions) == 20
            cancel_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CancelOrderAction)
            ]
            buy_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.BUY
            ]
            sell_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.SELL
            ]
            assert len(cancel_actions) == 10
            assert len(buy_actions) == len(sell_actions) == 5
            assert order_plan.cancelled == False
            assert order_plan.cancellable == False # full replace is not cancellable
            assert not order_plan.processed.is_set()
            assert order_plan.trigger_source == trigger_source

            # wait for orders to be created
            for _ in range(len(order_plan.order_actions)):
                await asyncio_tools.wait_asyncio_next_cycle()

            # ensure orders are properly created
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            assert len(open_orders) == 10
            assert sorted([f"{o.origin_price}{o.side.value}" for o in open_orders]) == sorted([
                f"{a.order_data.price}{a.order_data.side.value}" for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
            ])
            _get_reference_price_mock.reset_mock()
            submit_trading_evaluation_mock.reset_mock()


async def test_handle_market_making_orders_missing_funds_for_buy_orders():
    symbol = "BTC/USDT"
    async with _get_tools(symbol, additional_portfolio={"USDT": 15}) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        origin_submit_trading_evaluation = producer.submit_trading_evaluation
        with mock.patch.object(
            producer, "submit_trading_evaluation", mock.AsyncMock(side_effect=origin_submit_trading_evaluation)
        ) as submit_trading_evaluation_mock, mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ) as _get_reference_price_mock, mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ) as _get_daily_volume_mock:
            trigger_source = "ref_price"
            # 1. full replace as no order exist
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, False) is True
            _get_reference_price_mock.assert_called_once()
            _get_daily_volume_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_called_once()
            data = submit_trading_evaluation_mock.mock_calls[0].kwargs["data"]
            order_plan: market_making_trading.OrdersUpdatePlan = data[market_making_trading.MarketMakingTradingModeConsumer.ORDER_ACTIONS_PLAN_KEY]
            assert len(order_plan.order_actions) == 10
            buy_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.BUY
            ]
            sell_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.SELL
            ]
            assert len(buy_actions) == len(sell_actions) == 5
            assert order_plan.cancellable == False # full replace is not cancellable

            # wait for orders to be created
            for _ in range(len(order_plan.order_actions)):
                await asyncio_tools.wait_asyncio_next_cycle()

            # ensure orders are properly created
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # # only sell orders are created
            assert sorted([f"{o.origin_price}{o.side.value}" for o in open_orders]) == sorted([
                f"{a.order_data.price}{a.order_data.side.value}" for a in sell_actions
            ])
            _get_reference_price_mock.reset_mock()
            submit_trading_evaluation_mock.reset_mock()

            # 2. receive an update but orders are already in place: nothing to do
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, False) is True
            _get_reference_price_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_not_called()
            _get_reference_price_mock.reset_mock()
            submit_trading_evaluation_mock.reset_mock()

            # 3. an order got cancelled: recreate book
            await exchange_manager.trader.cancel_order(open_orders[0])
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, trigger_source, False) is True
            _get_reference_price_mock.assert_called_once()
            submit_trading_evaluation_mock.assert_called_once()
            data = submit_trading_evaluation_mock.mock_calls[0].kwargs["data"]
            order_plan: market_making_trading.OrdersUpdatePlan = data[market_making_trading.MarketMakingTradingModeConsumer.ORDER_ACTIONS_PLAN_KEY]
            assert len(order_plan.order_actions) == 9
            assert order_plan.cancellable == False # full replace is not cancellable
            buy_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.BUY
            ]
            assert not buy_actions
            sell_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CreateOrderAction)
                   and a.order_data.side == trading_enums.TradeOrderSide.SELL
            ]
            assert len(sell_actions) == 5
            cancel_actions = [
                a for a in order_plan.order_actions
                if isinstance(a, market_making_trading.CancelOrderAction)
            ]
            assert sorted([a.order for a in cancel_actions], key=lambda x: x.origin_price) == (
                sorted(open_orders[1:], key=lambda x: x.origin_price)
            )

            # wait for orders to be cancelled and created
            for _ in range(len(order_plan.order_actions)):
                await asyncio_tools.wait_asyncio_next_cycle()

            # ensure orders are properly created
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # # only sell orders are created
            assert sorted([f"{o.origin_price}{o.side.value}" for o in open_orders]) == sorted([
                f"{a.order_data.price}{a.order_data.side.value}" for a in sell_actions
            ])
            _get_reference_price_mock.reset_mock()
            submit_trading_evaluation_mock.reset_mock()


async def test_register_on_reference_exchanges_if_required():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        with mock.patch.object(
            producer, "_is_registered_on_all_reference_exchanges", mock.Mock()
        ) as is_registered_mock, mock.patch.object(
            producer, "_register_pair_requirement_on_reference_exchanges", mock.AsyncMock()
        ) as register_mock:
            # Test 1: Already registered - returns True immediately without calling register
            is_registered_mock.return_value = True
            result = await producer._register_on_reference_exchanges_if_required()
            assert result is True
            is_registered_mock.assert_called_once()
            register_mock.assert_not_called()

            is_registered_mock.reset_mock()

            # Test 2: Not registered, registration succeeds - calls register and returns True
            is_registered_mock.side_effect = [False, True]  # First call False, second call True
            result = await producer._register_on_reference_exchanges_if_required()
            assert result is True
            assert is_registered_mock.call_count == 2
            register_mock.assert_awaited_once()

            is_registered_mock.reset_mock()
            register_mock.reset_mock()

            # Test 3: Not registered, registration fails - calls register and returns False
            is_registered_mock.side_effect = [False, False]  # Both calls return False
            result = await producer._register_on_reference_exchanges_if_required()
            assert result is False
            assert is_registered_mock.call_count == 2
            register_mock.assert_awaited_once()


async def test_clamp_to_budget():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # disabled by default (0 = no limit): values are left untouched
        assert producer.max_base_budget == decimal.Decimal("0")
        assert producer.max_quote_budget == decimal.Decimal("0")
        assert producer._clamp_to_budget(decimal.Decimal("10"), decimal.Decimal("1000")) == (
            decimal.Decimal("10"), decimal.Decimal("1000")
        )

        # budget caps clamp values that exceed them
        producer.max_base_budget = decimal.Decimal("2")
        producer.max_quote_budget = decimal.Decimal("100")
        assert producer._clamp_to_budget(decimal.Decimal("10"), decimal.Decimal("1000")) == (
            decimal.Decimal("2"), decimal.Decimal("100")
        )
        # values already below the cap are left untouched
        assert producer._clamp_to_budget(decimal.Decimal("1"), decimal.Decimal("50")) == (
            decimal.Decimal("1"), decimal.Decimal("50")
        )


async def test_is_volatility_guard_triggered_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        assert producer.volatility_checker is None
        assert producer._is_volatility_guard_triggered(decimal.Decimal("1000")) is False


async def test_is_volatility_guard_triggered_delegates_to_checker():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.volatility_checker = mock.Mock()
        producer.volatility_checker.on_new_price = mock.Mock(return_value=(True, "price spiked"))
        assert producer._is_volatility_guard_triggered(decimal.Decimal("1234")) is True
        producer.volatility_checker.on_new_price.assert_called_once_with(decimal.Decimal("1234"))

        producer.volatility_checker.on_new_price = mock.Mock(return_value=(False, None))
        assert producer._is_volatility_guard_triggered(decimal.Decimal("1234")) is False


async def test_handle_market_making_orders_widens_spread_on_volatility_guard():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        producer.volatility_spread_multiplier = decimal.Decimal("2")
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ), mock.patch.object(
            producer, "_is_volatility_guard_triggered", mock.Mock(return_value=True)
        ), mock.patch.object(
            producer.trading_mode, "get_order_book_distribution",
            mock.Mock(side_effect=producer.trading_mode.get_order_book_distribution)
        ) as get_distribution_mock:
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            # inventory skew and the fill-rate breaker are disabled by default (test config doesn't set
            # max_inventory_skew_percent / max_fill_rate_multiplier): only spread_multiplier is non-neutral
            get_distribution_mock.assert_called_once_with(
                producer.symbol_trading_config,
                spread_multiplier=producer.volatility_spread_multiplier,
                bid_volume_scale=decimal.Decimal("1"),
                ask_volume_scale=decimal.Decimal("1"),
                bids_count_override=None,
                asks_count_override=None,
            )


async def test_handle_market_making_orders_does_not_rebuild_distribution_without_volatility_guard():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ), mock.patch.object(
            producer, "_is_volatility_guard_triggered", mock.Mock(return_value=False)
        ), mock.patch.object(
            producer.trading_mode, "get_order_book_distribution", mock.Mock()
        ) as get_distribution_mock:
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            get_distribution_mock.assert_not_called()


def _make_order_notification(status, order_id="order-1", order_type=trading_enums.TradeOrderType.LIMIT.value):
    return {
        trading_enums.ExchangeConstantsOrderColumns.ID.value: order_id,
        trading_enums.ExchangeConstantsOrderColumns.TYPE.value: order_type,
        trading_enums.ExchangeConstantsOrderColumns.STATUS.value: status,
        trading_enums.ExchangeConstantsOrderColumns.SIDE.value: "buy",
    }


async def test_order_notification_callback_reacts_to_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        order = _make_order_notification(trading_enums.OrderStatus.FILLED.value)
        with mock.patch.object(
            producer, "order_filled_callback", mock.AsyncMock()
        ) as filled_mock, mock.patch.object(
            producer, "order_cancelled_callback", mock.AsyncMock()
        ) as cancelled_mock:
            await mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", True
            )
            filled_mock.assert_awaited_once_with(order)
            cancelled_mock.assert_not_called()


async def test_order_notification_callback_ignores_own_cancel():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        producer.own_cancelled_order_ids.add("order-1")
        order = _make_order_notification(trading_enums.OrderStatus.CANCELED.value)
        with mock.patch.object(
            producer, "order_cancelled_callback", mock.AsyncMock()
        ) as cancelled_mock:
            await mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", True
            )
            cancelled_mock.assert_not_called()
            # consumed: no longer tracked once observed
            assert "order-1" not in producer.own_cancelled_order_ids


async def test_order_notification_callback_reacts_to_external_cancel():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        assert "order-1" not in producer.own_cancelled_order_ids
        order = _make_order_notification(trading_enums.OrderStatus.CANCELED.value)
        with mock.patch.object(
            producer, "order_cancelled_callback", mock.AsyncMock()
        ) as cancelled_mock:
            await mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", False
            )
            cancelled_mock.assert_awaited_once_with(order)


async def test_order_notification_callback_ignores_non_limit_orders():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        order = _make_order_notification(
            trading_enums.OrderStatus.FILLED.value, order_type=trading_enums.TradeOrderType.MARKET.value
        )
        with mock.patch.object(
            producer, "order_filled_callback", mock.AsyncMock()
        ) as filled_mock:
            await mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", True
            )
            filled_mock.assert_not_called()


async def test_cancel_order_action_tracks_own_cancelled_order_id():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ):
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()

        open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
        assert open_orders
        target_order = open_orders[0]
        with mock.patch.object(
            producer.trading_mode, "cancel_order", mock.AsyncMock()
        ):
            await consumer._process_action(
                market_making_trading.CancelOrderAction(target_order), price, SYMBOL_MARKET, {}, [], []
            )
        assert target_order.order_id in producer.own_cancelled_order_ids


def _make_filled_order_notification(side, order_id="order-1", filled="1"):
    return {
        trading_enums.ExchangeConstantsOrderColumns.ID.value: order_id,
        trading_enums.ExchangeConstantsOrderColumns.TYPE.value: trading_enums.TradeOrderType.LIMIT.value,
        trading_enums.ExchangeConstantsOrderColumns.STATUS.value: trading_enums.OrderStatus.FILLED.value,
        trading_enums.ExchangeConstantsOrderColumns.SIDE.value: side,
        trading_enums.ExchangeConstantsOrderColumns.FILLED.value: filled,
    }


async def test_allocate_entry_ids_for_sell_single_entry():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        # partial consumption: leftover stays in the FIFO queue
        consumed = producer.allocate_entry_ids_for_sell(decimal.Decimal("1"))
        assert consumed == [("buy-1", decimal.Decimal("1"))]
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1"))]
        # fully consume the remainder
        consumed = producer.allocate_entry_ids_for_sell(decimal.Decimal("1"))
        assert consumed == [("buy-1", decimal.Decimal("1"))]
        assert list(producer._unmatched_buy_entries) == []


async def test_allocate_entry_ids_for_sell_spans_multiple_entries():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_own_buy_order("buy-2")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("1"))
        producer.register_buy_fill_for_pnl_matching("buy-2", decimal.Decimal("1"))
        consumed = producer.allocate_entry_ids_for_sell(decimal.Decimal("1.5"))
        assert consumed == [("buy-1", decimal.Decimal("1")), ("buy-2", decimal.Decimal("0.5"))]
        assert list(producer._unmatched_buy_entries) == [("buy-2", decimal.Decimal("0.5"))]


async def test_allocate_entry_ids_for_sell_empty_queue():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        assert producer.allocate_entry_ids_for_sell(decimal.Decimal("1")) == []


async def test_allocate_entry_ids_for_sell_more_than_available():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("1"))
        # only a partial allocation is returned when demand exceeds unmatched supply
        consumed = producer.allocate_entry_ids_for_sell(decimal.Decimal("5"))
        assert consumed == [("buy-1", decimal.Decimal("1"))]
        assert list(producer._unmatched_buy_entries) == []


async def test_register_buy_fill_for_pnl_matching_ignores_zero():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("0"))
        assert list(producer._unmatched_buy_entries) == []


async def test_register_buy_fill_for_pnl_matching_ignores_non_own_order():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # never registered via register_own_buy_order: e.g. an order manually placed on the same
        # account rather than created by this bot's own trading logic
        producer.register_buy_fill_for_pnl_matching("not-ours", decimal.Decimal("1.5"))
        assert list(producer._unmatched_buy_entries) == []


async def test_order_filled_callback_buy_registers_fifo_entry():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.BUY.value, order_id="buy-1", filled="1.5"
            )
            await producer.order_filled_callback(order)
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1.5"))]


async def test_order_filled_callback_buy_ignores_duplicate_fill_notification():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.BUY.value, order_id="buy-1", filled="1.5"
            )
            # the same FILLED notification can be delivered more than once for the same order:
            # must not double-count the buy quantity in the FIFO queue
            await producer.order_filled_callback(order)
            await producer.order_filled_callback(order)
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1.5"))]


async def test_order_filled_callback_ignores_non_own_buy_fills():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.BUY.value, order_id="not-ours", filled="1.5"
            )
            # this order was never registered via register_own_buy_order (e.g. placed manually on the
            # same account): it must not be treated as this bot's own cost-basis inventory
            await producer.order_filled_callback(order)
        assert list(producer._unmatched_buy_entries) == []


async def test_order_notification_callback_cancel_forgets_own_order():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        producer.register_own_sell_order("order-1")
        order = _make_order_notification(trading_enums.OrderStatus.CANCELED.value, order_id="order-1")
        with mock.patch.object(producer, "order_cancelled_callback", mock.AsyncMock()):
            await mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", False
            )
        # a cancelled order will never produce a trade: stop tracking it as a PnL-matching candidate
        assert "order-1" not in producer._own_sell_order_ids


def _make_sell_trade_dict(order_id, amount="1", old=False):
    return {
        trading_enums.ExchangeConstantsOrderColumns.ORDER_ID.value: order_id,
        trading_enums.ExchangeConstantsOrderColumns.TYPE.value: trading_enums.TradeOrderType.LIMIT.value,
        trading_enums.ExchangeConstantsOrderColumns.SIDE.value: trading_enums.TradeOrderSide.SELL.value,
        trading_enums.ExchangeConstantsOrderColumns.AMOUNT.value: amount,
    }


class _FakeTrade:
    def __init__(self):
        self.associated_entry_ids = None


async def test_tag_sell_trade_with_fifo_entry_tags_and_consumes():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        producer.register_own_sell_order("sell-1")
        fake_trade = _FakeTrade()
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades",
            mock.Mock(return_value=[fake_trade])
        ) as get_trades_mock:
            producer.tag_sell_trade_with_fifo_entry(_make_sell_trade_dict("sell-1", amount="1"))
        get_trades_mock.assert_called_once_with(origin_order_id="sell-1")
        assert fake_trade.associated_entry_ids == ["buy-1"]
        # only 1 of the 2 unmatched BTC was consumed: the remainder stays queued
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1"))]
        # one-shot: no longer tracked as a pending own-sell once its trade has been tagged
        assert "sell-1" not in producer._own_sell_order_ids


async def test_tag_sell_trade_with_fifo_entry_ignores_non_own_sell():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        # "sell-1" was never registered via register_own_sell_order (e.g. placed manually on the
        # same account): it must not consume this bot's own FIFO cost-basis inventory
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades", mock.Mock()
        ) as get_trades_mock:
            producer.tag_sell_trade_with_fifo_entry(_make_sell_trade_dict("sell-1", amount="1"))
        get_trades_mock.assert_not_called()
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("2"))]


async def test_tag_sell_trade_with_fifo_entry_no_op_when_fifo_empty():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_sell_order("sell-1")
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades", mock.Mock()
        ) as get_trades_mock:
            producer.tag_sell_trade_with_fifo_entry(_make_sell_trade_dict("sell-1", amount="1"))
        # nothing to tag with: don't even bother looking up the trade
        get_trades_mock.assert_not_called()
        # still consumed from own_sell_order_ids: this sell has been accounted for either way
        assert "sell-1" not in producer._own_sell_order_ids


async def test_trade_notification_callback_ignores_old_trade():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        producer.register_own_sell_order("sell-1")
        with mock.patch.object(producer, "tag_sell_trade_with_fifo_entry", mock.Mock()) as tag_mock:
            await mode._trade_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol,
                _make_sell_trade_dict("sell-1"), True
            )
        tag_mock.assert_not_called()


async def test_trade_notification_callback_ignores_non_sell():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        buy_trade = _make_sell_trade_dict("buy-1")
        buy_trade[trading_enums.ExchangeConstantsOrderColumns.SIDE.value] = trading_enums.TradeOrderSide.BUY.value
        with mock.patch.object(producer, "tag_sell_trade_with_fifo_entry", mock.Mock()) as tag_mock:
            await mode._trade_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, buy_trade, False
            )
        tag_mock.assert_not_called()


async def test_trade_notification_callback_tags_new_sell_trade():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        mode = producer.trading_mode
        trade_dict = _make_sell_trade_dict("sell-1")
        with mock.patch.object(producer, "tag_sell_trade_with_fifo_entry", mock.Mock()) as tag_mock:
            await mode._trade_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, trade_dict, False
            )
        tag_mock.assert_called_once_with(trade_dict)


async def test_consumer_create_order_registers_own_sell_order():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        order_data = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("1"),
            price=decimal.Decimal("1000"),
            symbol=symbol,
        )
        created_orders = await consumer.create_order(order_data, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created_orders) == 1
        # untagged at creation time: FIFO matching now happens once the trade is recorded
        assert not created_orders[0].associated_entry_ids
        assert created_orders[0].order_id in producer._own_sell_order_ids


async def test_consumer_create_order_buy_does_not_touch_fifo_state():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        order_data = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.9"),
            price=decimal.Decimal("1000"),
            symbol=symbol,
        )
        created_orders = await consumer.create_order(order_data, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created_orders) == 1
        assert not created_orders[0].associated_entry_ids
        # untouched: buys never consume or get tagged with FIFO entries
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("2"))]


async def test_consumer_create_order_registers_own_buy_order():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        order_data = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.9"),
            price=decimal.Decimal("1000"),
            symbol=symbol,
        )
        created_orders = await consumer.create_order(order_data, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created_orders) == 1
        # the newly created buy order is now trackable as a future PnL-matching entry once it fills
        assert created_orders[0].order_id in producer._own_buy_order_ids


async def test_consumer_create_order_skips_self_cross():
    # reproduces the race condition found live: order replace cancels/creates one level at a time
    # (see _get_alternated_cancel_and_create_order_actions), so a new order can be submitted while a
    # stale, further-out order on the opposite side is still open on the exchange. If the new order's
    # price reaches past that still-open order, create_order must refuse it rather than let the two
    # match each other for real -- checked here directly, independently of whatever produced the
    # crossing price upstream.
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        stale_sell = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("999"),
            symbol=symbol,
        )
        created = await consumer.create_order(stale_sell, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created) == 1

        # a new buy priced at or above that still-open sell would cross it: must be skipped
        crossing_buy = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("999"),
            symbol=symbol,
        )
        assert await consumer.create_order(crossing_buy, decimal.Decimal("1000"), SYMBOL_MARKET) == []

        # even further past the stale sell: still skipped
        far_crossing_buy = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("1050"),
            symbol=symbol,
        )
        assert await consumer.create_order(far_crossing_buy, decimal.Decimal("1000"), SYMBOL_MARKET) == []

        # a non-crossing buy (below the stale sell) is unaffected
        safe_buy = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("998"),
            symbol=symbol,
        )
        assert len(await consumer.create_order(safe_buy, decimal.Decimal("1000"), SYMBOL_MARKET)) == 1


async def test_consumer_create_order_skips_self_cross_symmetric_sell_side():
    # same guard, opposite direction: a new sell priced at or below a still-open stale buy is skipped
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        stale_buy = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("1001"),
            symbol=symbol,
        )
        created = await consumer.create_order(stale_buy, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created) == 1

        crossing_sell = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("1001"),
            symbol=symbol,
        )
        assert await consumer.create_order(crossing_sell, decimal.Decimal("1000"), SYMBOL_MARKET) == []

        safe_sell = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("1002"),
            symbol=symbol,
        )
        assert len(await consumer.create_order(safe_sell, decimal.Decimal("1000"), SYMBOL_MARKET)) == 1


async def test_consumer_create_order_skips_self_cross_during_cancel_confirmation_grace_period():
    # some exchanges (confirmed on Safetrade) accept a cancel request while the order is still
    # "queued" for removal, not actually off the live book yet -- so the order can vanish from
    # OctoBot's local open-orders view before the exchange has genuinely removed it. This guards that
    # gap: a just-cancelled price stays "dangerous" for CANCEL_CONFIRMATION_GRACE_SECONDS even though
    # it's no longer in get_open_orders(), and stops blocking once the grace period elapses.
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._record_cancel_for_self_cross_guard(trading_enums.TradeOrderSide.SELL, decimal.Decimal("999"))

        crossing_buy = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.BUY,
            quantity=decimal.Decimal("0.01"),
            price=decimal.Decimal("999"),
            symbol=symbol,
        )
        with mock.patch.object(
            exchange_manager.exchange, "get_exchange_current_time",
            return_value=exchange_manager.exchange.get_exchange_current_time(),
        ):
            assert await consumer.create_order(crossing_buy, decimal.Decimal("1000"), SYMBOL_MARKET) == []

        # once the grace period has elapsed, the same price is no longer blocked
        future_time = (
            exchange_manager.exchange.get_exchange_current_time()
            + producer.CANCEL_CONFIRMATION_GRACE_SECONDS + 1
        )
        with mock.patch.object(exchange_manager.exchange, "get_exchange_current_time", return_value=future_time):
            assert len(await consumer.create_order(crossing_buy, decimal.Decimal("1000"), SYMBOL_MARKET)) == 1


class _FakeRunDatabase:
    def __init__(self):
        self.tables = {}

    async def replace_all(self, table_name, rows):
        self.tables[table_name] = rows

    async def all(self, table_name):
        return self.tables.get(table_name, [])

    async def flush(self):
        pass


async def test_get_pnl_matching_state_db_none_without_bot_id():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # test harness trading modes are never assigned a bot_id: persistence must no-op, not raise
        assert not producer.trading_mode.bot_id
        assert producer._get_pnl_matching_state_db() is None


async def test_save_pnl_matching_state_no_op_without_db():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=None)):
            # must not raise when there is nowhere to persist to (ex: no bot_id yet)
            await producer.save_pnl_matching_state()


async def test_save_pnl_matching_state_no_op_before_initial_load():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        fake_db = _FakeRunDatabase()
        # simulate real disk state from a previous run, already present before this producer
        # ever calls load_pnl_matching_state() (e.g. the exchange replaying historical trades
        # through _trade_notification_callback before start() gets to load): saving now, with
        # this producer's still-empty freshly-constructed state, must not clobber it
        fake_db.tables[producer._pnl_matching_state_table_name] = [{
            "unmatched_buy_entries": [["buy-1", "2"]],
            "own_buy_order_ids": [],
            "own_sell_order_ids": [],
            "registered_buy_fill_order_ids": ["buy-1"],
            "sell_creation_allocations": {},
        }]
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=fake_db)):
            assert not producer._pnl_state_loaded
            await producer.save_pnl_matching_state()
            rows = await fake_db.all(producer._pnl_matching_state_table_name)
        assert rows[0]["unmatched_buy_entries"] == [["buy-1", "2"]]


async def test_load_pnl_matching_state_no_op_without_db():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=None)):
            await producer.load_pnl_matching_state()
        assert list(producer._unmatched_buy_entries) == []


async def test_save_then_load_pnl_matching_state_round_trip():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        fake_db = _FakeRunDatabase()
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=fake_db)):
            # save_pnl_matching_state() is a no-op until the initial load has run at least once
            # (otherwise this producer's still-empty startup state could clobber real saved data)
            await producer.load_pnl_matching_state()

            producer.register_own_buy_order("buy-1")
            producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("1.5"))
            producer.register_own_buy_order("buy-2")
            producer.register_own_sell_order("sell-1")
            await producer.save_pnl_matching_state()

            # simulate a restart: fresh in-memory state, then reload from the (fake) disk-backed db
            producer._unmatched_buy_entries.clear()
            producer._own_buy_order_ids.clear()
            producer._own_sell_order_ids.clear()
            producer._registered_buy_fill_order_ids.clear()

            await producer.load_pnl_matching_state()

        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1.5"))]
        assert producer._own_buy_order_ids == {"buy-2"}
        assert producer._own_sell_order_ids == {"sell-1"}
        assert producer._registered_buy_fill_order_ids == {"buy-1"}


async def test_save_pnl_matching_state_swallows_write_errors():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        broken_db = mock.Mock()
        broken_db.replace_all = mock.AsyncMock(side_effect=RuntimeError("disk full"))
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=broken_db)):
            # a persistence failure must never propagate and interrupt live order handling
            await producer.save_pnl_matching_state()


async def test_load_pnl_matching_state_swallows_read_errors():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        broken_db = mock.Mock()
        broken_db.all = mock.AsyncMock(side_effect=RuntimeError("corrupt file"))
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=broken_db)):
            await producer.load_pnl_matching_state()
        assert list(producer._unmatched_buy_entries) == []


# --- protection state persistence (drawdown breaker, fill-rate cooldowns, relist, round-trip guard) ---

async def test_save_protection_state_no_op_before_initial_load():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        fake_db = _FakeRunDatabase()
        # a real latched breaker from a previous run, already on disk before this producer ever
        # calls load_protection_state(): saving now with fresh-constructed defaults must not clobber it
        fake_db.tables[producer._protection_state_table_name()] = [{
            "drawdown_breaker_triggered": True,
            "portfolio_value_high_water_mark": "1000",
            "fill_rate_cooldown_until_by_side": {},
            "pending_relist_base_amount": "0",
            "last_fill_price_by_side": {},
        }]
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=fake_db)):
            assert not producer._protection_state_loaded
            await producer.save_protection_state()
            rows = await fake_db.all(producer._protection_state_table_name())
        assert rows[0]["drawdown_breaker_triggered"] is True


async def test_save_then_load_protection_state_round_trip():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        fake_db = _FakeRunDatabase()
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=fake_db)):
            await producer.load_protection_state()

            producer._drawdown_breaker_triggered = True
            producer._portfolio_value_high_water_mark = decimal.Decimal("12345.67")
            producer._fill_rate_cooldown_until_by_side[trading_enums.TradeOrderSide.SELL] = 999.0
            producer._pending_relist_base_amount = decimal.Decimal("3.5")
            producer._last_fill_price_by_side[trading_enums.TradeOrderSide.BUY] = (decimal.Decimal("100"), 500.0)
            await producer.save_protection_state()

            # simulate a restart: fresh in-memory defaults, then reload from the (fake) disk-backed db
            producer._drawdown_breaker_triggered = False
            producer._portfolio_value_high_water_mark = decimal.Decimal("0")
            producer._fill_rate_cooldown_until_by_side.clear()
            producer._pending_relist_base_amount = decimal.Decimal("0")
            producer._last_fill_price_by_side.clear()

            await producer.load_protection_state()

        assert producer._drawdown_breaker_triggered is True
        assert producer._portfolio_value_high_water_mark == decimal.Decimal("12345.67")
        assert producer._fill_rate_cooldown_until_by_side == {trading_enums.TradeOrderSide.SELL: 999.0}
        assert producer._pending_relist_base_amount == decimal.Decimal("3.5")
        assert producer._last_fill_price_by_side == {
            trading_enums.TradeOrderSide.BUY: (decimal.Decimal("100"), 500.0)
        }


async def test_save_protection_state_swallows_write_errors():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        broken_db = mock.Mock()
        broken_db.replace_all = mock.AsyncMock(side_effect=RuntimeError("disk full"))
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=broken_db)):
            producer._protection_state_loaded = True
            # a persistence failure must never propagate and interrupt live order handling
            await producer.save_protection_state()


async def test_load_protection_state_swallows_read_errors():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        broken_db = mock.Mock()
        broken_db.all = mock.AsyncMock(side_effect=RuntimeError("corrupt file"))
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=broken_db)):
            await producer.load_protection_state()
        assert producer._drawdown_breaker_triggered is False


async def test_consumer_create_order_sell_tags_from_fifo_at_creation():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        order_data = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("1"),
            price=decimal.Decimal("1000"),
            symbol=symbol,
        )
        created_orders = await consumer.create_order(order_data, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert len(created_orders) == 1
        # tagged immediately at creation, using the FIFO entry already available: this is what
        # survives a bot restart, since it's persisted with the order rather than the trade
        assert created_orders[0].associated_entry_ids == ["buy-1"]
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1"))]
        assert producer._sell_creation_allocations[created_orders[0].order_id] == [("buy-1", decimal.Decimal("1"))]


async def test_consumer_create_order_sell_creation_failure_returns_fifo_entries():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        order_data = market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=decimal.Decimal("1"),
            price=decimal.Decimal("1000"),
            symbol=symbol,
        )
        with mock.patch.object(producer.trading_mode, "create_order", mock.AsyncMock(return_value=None)):
            created_orders = await consumer.create_order(order_data, decimal.Decimal("1000"), SYMBOL_MARKET)
        assert created_orders == []
        # the tentative allocation must be given back: nothing was actually created to hold it
        # (the FIFO doesn't merge adjacent same-order-id entries back together, so this may be split
        # into more than one tuple: check the total returned quantity for this buy order instead)
        returned_qty = sum(
            qty for order_id, qty in producer._unmatched_buy_entries if order_id == "buy-1"
        )
        assert returned_qty == decimal.Decimal("2")
        assert producer._sell_creation_allocations == {}
        assert producer._sell_creation_allocations == {}


async def test_order_notification_callback_cancel_returns_creation_allocation_to_fifo():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_sell_order("sell-1")
        producer.record_sell_creation_allocation("sell-1", [("buy-1", decimal.Decimal("1"))])
        order = _make_order_notification(trading_enums.OrderStatus.CANCELED.value, order_id="sell-1")
        with mock.patch.object(producer, "order_cancelled_callback", mock.AsyncMock()):
            await producer.trading_mode._order_notification_callback(
                "safetrade", exchange_manager.id, "BTC", symbol, order, "state_transition", False
            )
        assert "sell-1" not in producer._own_sell_order_ids
        assert "sell-1" not in producer._sell_creation_allocations
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1"))]


async def test_tag_sell_trade_with_fifo_entry_tops_up_beyond_creation_allocation():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # only half of the sell's quantity was covered by the FIFO at creation time
        producer.register_own_sell_order("sell-1")
        producer.record_sell_creation_allocation("sell-1", [("buy-1", decimal.Decimal("1"))])
        # a further buy filled after the sell was created but before it filled (DCA)
        producer.register_own_buy_order("buy-2")
        producer.register_buy_fill_for_pnl_matching("buy-2", decimal.Decimal("1"))
        fake_trade = _FakeTrade()
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades",
            mock.Mock(return_value=[fake_trade])
        ):
            producer.tag_sell_trade_with_fifo_entry(_make_sell_trade_dict("sell-1", amount="2"))
        # only the shortfall (2 - 1 already allocated at creation) is topped up here
        assert fake_trade.associated_entry_ids == ["buy-2"]
        assert "sell-1" not in producer._sell_creation_allocations
        assert list(producer._unmatched_buy_entries) == []


async def test_tag_sell_trade_with_fifo_entry_no_top_up_when_creation_allocation_covers_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_sell_order("sell-1")
        producer.record_sell_creation_allocation("sell-1", [("buy-1", decimal.Decimal("1"))])
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades", mock.Mock()
        ) as get_trades_mock:
            producer.tag_sell_trade_with_fifo_entry(_make_sell_trade_dict("sell-1", amount="1"))
        # fully covered already at creation: no need to look up/mutate the trade at all
        get_trades_mock.assert_not_called()
        assert "sell-1" not in producer._sell_creation_allocations


async def test_reconcile_missed_fills_registers_untracked_buy_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        fake_trade = _FakeTrade()
        fake_trade.executed_quantity = decimal.Decimal("1.5")
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades",
            mock.Mock(return_value=[fake_trade])
        ):
            reconciled = producer.reconcile_missed_fills()
        assert reconciled is True
        assert "buy-1" not in producer._own_buy_order_ids
        assert list(producer._unmatched_buy_entries) == [("buy-1", decimal.Decimal("1.5"))]


async def test_reconcile_missed_fills_tags_untracked_sell_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_buy_fill_for_pnl_matching("buy-1", decimal.Decimal("2"))
        producer.register_own_sell_order("sell-1")
        fake_trade = _FakeTrade()
        fake_trade.executed_quantity = decimal.Decimal("1")
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades",
            mock.Mock(return_value=[fake_trade])
        ):
            reconciled = producer.reconcile_missed_fills()
        assert reconciled is True
        assert "sell-1" not in producer._own_sell_order_ids
        assert fake_trade.associated_entry_ids == ["buy-1"]


async def test_reconcile_missed_fills_no_op_when_nothing_tracked_or_no_trades():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        producer.register_own_sell_order("sell-1")
        with mock.patch.object(
            exchange_manager.exchange_personal_data.trades_manager, "get_trades", mock.Mock(return_value=[])
        ):
            reconciled = producer.reconcile_missed_fills()
        assert reconciled is False
        assert "buy-1" in producer._own_buy_order_ids
        assert "sell-1" in producer._own_sell_order_ids


async def test_save_then_load_pnl_matching_state_round_trips_sell_creation_allocations():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        fake_db = _FakeRunDatabase()
        with mock.patch.object(producer, "_get_pnl_matching_state_db", mock.Mock(return_value=fake_db)):
            await producer.load_pnl_matching_state()
            producer.record_sell_creation_allocation("sell-1", [("buy-1", decimal.Decimal("0.5"))])
            await producer.save_pnl_matching_state()
            producer._sell_creation_allocations = {}
            await producer.load_pnl_matching_state()
        assert producer._sell_creation_allocations == {"sell-1": [("buy-1", decimal.Decimal("0.5"))]}


# --- inventory skew ---

async def test_get_inventory_skew_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # disabled (0) by default: same convention as the volatility guard
        assert producer.max_inventory_skew_percent == decimal.Decimal("0")
        assert producer._get_inventory_skew(
            decimal.Decimal("10"), decimal.Decimal("1000"), decimal.Decimal("1000")
        ) == (decimal.Decimal("1"), decimal.Decimal("1"))


async def test_get_inventory_skew_neutral_at_target_ratio():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.target_base_ratio = decimal.Decimal("0.5")
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        # base_value == quote_value == 500: base_weight == 0.5 == target -> no skew
        bid_scale, ask_scale = producer._get_inventory_skew(
            decimal.Decimal("0.5"), decimal.Decimal("500"), decimal.Decimal("1000")
        )
        assert bid_scale == decimal.Decimal("1")
        assert ask_scale == decimal.Decimal("1")


async def test_get_inventory_skew_shrinks_bids_when_fully_base_heavy():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.target_base_ratio = decimal.Decimal("0.5")
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        # all base, no quote: base_weight == 1, at the furthest possible extreme -> full-strength skew
        bid_scale, ask_scale = producer._get_inventory_skew(
            decimal.Decimal("10"), decimal.Decimal("0"), decimal.Decimal("1000")
        )
        assert ask_scale == decimal.Decimal("1")
        assert bid_scale == decimal.Decimal("0.5")


async def test_get_inventory_skew_shrinks_asks_when_fully_quote_heavy():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.target_base_ratio = decimal.Decimal("0.5")
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        # all quote, no base: base_weight == 0, at the furthest possible extreme -> full-strength skew
        bid_scale, ask_scale = producer._get_inventory_skew(
            decimal.Decimal("0"), decimal.Decimal("1000"), decimal.Decimal("1000")
        )
        assert bid_scale == decimal.Decimal("1")
        assert ask_scale == decimal.Decimal("0.5")


async def test_get_inventory_skew_partial_deviation_scales_linearly():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.target_base_ratio = decimal.Decimal("0.5")
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        # base_value=3000, quote_value=1000 -> base_weight=0.75, deviation=0.25, normalizer=0.5,
        # skew=0.5 (half-way to the extreme) -> bid_scale shrinks by half of max_inventory_skew_percent
        bid_scale, ask_scale = producer._get_inventory_skew(
            decimal.Decimal("3"), decimal.Decimal("1000"), decimal.Decimal("1000")
        )
        assert bid_scale == decimal.Decimal("0.75")
        assert ask_scale == decimal.Decimal("1")


async def test_get_inventory_skew_no_op_with_zero_reference_price():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        assert producer._get_inventory_skew(
            decimal.Decimal("1"), decimal.Decimal("1"), decimal.Decimal("0")
        ) == (decimal.Decimal("1"), decimal.Decimal("1"))


async def test_handle_market_making_orders_applies_inventory_skew():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        producer.target_base_ratio = decimal.Decimal("0.5")
        producer.max_inventory_skew_percent = decimal.Decimal("50")
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ), mock.patch.object(
            producer.trading_mode, "get_order_book_distribution",
            mock.Mock(side_effect=producer.trading_mode.get_order_book_distribution)
        ) as get_distribution_mock:
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            # test portfolio holds 10 BTC / 1000 USDT: base-heavy -> bids should shrink, asks untouched
            bid_scale, ask_scale = producer._get_inventory_skew(
                decimal.Decimal("10"), decimal.Decimal("1000"), price
            )
            get_distribution_mock.assert_called_once_with(
                producer.symbol_trading_config,
                spread_multiplier=decimal.Decimal("1"),
                bid_volume_scale=bid_scale,
                ask_volume_scale=ask_scale,
                bids_count_override=None,
                asks_count_override=None,
            )
            assert bid_scale < decimal.Decimal("1")
            assert ask_scale == decimal.Decimal("1")


# --- guaranteed post-buy relist ---

def _make_create_sell_action(price, quantity, symbol="BTC/USDT"):
    return market_making_trading.CreateOrderAction(
        market_making_trading.OrderData(
            side=trading_enums.TradeOrderSide.SELL,
            quantity=quantity,
            price=decimal.Decimal(str(price)),
            symbol=symbol,
        )
    )


async def test_apply_pending_relist_no_op_when_nothing_pending():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        plan = market_making_trading.OrdersUpdatePlan()
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("1000"))
        assert plan.order_actions == []
        assert producer._pending_relist_base_amount == decimal.Decimal("0")


async def test_apply_pending_relist_already_covered_by_recompute():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._pending_relist_base_amount = decimal.Decimal("1")
        sell_action = _make_create_sell_action("1010", decimal.Decimal("2"))
        plan = market_making_trading.OrdersUpdatePlan([sell_action])
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("1000"))
        # already >= the pending amount: left untouched
        assert sell_action.order_data.quantity == decimal.Decimal("2")
        assert len(plan.order_actions) == 1
        assert producer._pending_relist_base_amount == decimal.Decimal("0")


async def test_apply_pending_relist_bumps_closest_ask_on_shortfall():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._pending_relist_base_amount = decimal.Decimal("5")
        closer_sell = _make_create_sell_action("1010", decimal.Decimal("1"))
        farther_sell = _make_create_sell_action("1020", decimal.Decimal("1"))
        plan = market_making_trading.OrdersUpdatePlan([farther_sell, closer_sell])
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("1000"))
        # shortfall = 5 - (1 + 1) = 3, added to the closest-priced (lowest price) sell create action
        assert closer_sell.order_data.quantity == decimal.Decimal("4")
        assert farther_sell.order_data.quantity == decimal.Decimal("1")
        assert producer._pending_relist_base_amount == decimal.Decimal("0")


async def test_apply_pending_relist_adds_new_ask_when_none_exist():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._pending_relist_base_amount = decimal.Decimal("3")
        plan = market_making_trading.OrdersUpdatePlan()
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("1000"))
        assert len(plan.order_actions) == 1
        action = plan.order_actions[0]
        assert isinstance(action, market_making_trading.CreateOrderAction)
        assert action.order_data.side == trading_enums.TradeOrderSide.SELL
        assert action.order_data.quantity == decimal.Decimal("3")
        # priced just above reference price by the configured min_spread
        assert float(action.order_data.price) == pytest.approx(
            float(decimal.Decimal("1000") * (decimal.Decimal("1") + producer.order_book_distribution.min_spread))
        )
        assert producer._pending_relist_base_amount == decimal.Decimal("0")


async def test_apply_pending_relist_caps_shortfall_to_available_base():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # confirmed live: relisting the raw filled quantity verbatim can exceed what's actually free
        # (eg. exchange fee-reservation overhead) -- must cap to available_base, not apply it blindly
        producer._pending_relist_base_amount = decimal.Decimal("5")
        plan = market_making_trading.OrdersUpdatePlan()
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("2"))
        assert len(plan.order_actions) == 1
        action = plan.order_actions[0]
        assert action.order_data.quantity == decimal.Decimal("2")
        # the uncovered remainder (5 - 2 = 3) stays pending for a later cycle, not dropped
        assert producer._pending_relist_base_amount == decimal.Decimal("3")


async def test_apply_pending_relist_defers_entirely_when_nothing_available():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._pending_relist_base_amount = decimal.Decimal("5")
        plan = market_making_trading.OrdersUpdatePlan()
        producer._apply_pending_relist(plan, decimal.Decimal("1000"), SYMBOL_MARKET, decimal.Decimal("0"))
        assert plan.order_actions == []
        # nothing created, and the full guarantee is preserved for later instead of being dropped
        assert producer._pending_relist_base_amount == decimal.Decimal("5")


async def test_order_filled_callback_buy_sets_pending_relist_amount():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.BUY.value, order_id="buy-1", filled="1.5"
            )
            order[trading_enums.ExchangeConstantsOrderColumns.PRICE.value] = "1000"
            await producer.order_filled_callback(order)
        assert producer._pending_relist_base_amount == decimal.Decimal("1.5")


async def test_order_filled_callback_sell_does_not_set_pending_relist_amount():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.SELL.value, order_id="sell-1", filled="1.5"
            )
            order[trading_enums.ExchangeConstantsOrderColumns.PRICE.value] = "1000"
            await producer.order_filled_callback(order)
        assert producer._pending_relist_base_amount == decimal.Decimal("0")


async def test_order_filled_callback_missing_price_does_not_raise():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.register_own_buy_order("buy-1")
        with mock.patch.object(producer, "_ensure_market_making_orders", mock.AsyncMock()):
            # no PRICE key at all: must not raise (defensive .get, not direct indexing)
            order = _make_filled_order_notification(
                trading_enums.TradeOrderSide.BUY.value, order_id="buy-1", filled="1.5"
            )
            await producer.order_filled_callback(order)
        assert producer._pending_relist_base_amount == decimal.Decimal("1.5")


# --- fill-rate circuit breaker ---

async def test_side_fill_rate_tracker_accumulates_within_window():
    tracker = market_making_trading.SideFillRateTracker(window_in_minutes=5)
    t0 = 1_000_000.0
    tracker.on_fill(decimal.Decimal("100"), t0)
    tracker.on_fill(decimal.Decimal("50"), t0 + 10)
    assert tracker.get_filled_quote_value_in_window(t0 + 10) == decimal.Decimal("150")


async def test_side_fill_rate_tracker_evicts_old_buckets_outside_window():
    tracker = market_making_trading.SideFillRateTracker(window_in_minutes=5)
    t0 = 1_000_000.0
    tracker.on_fill(decimal.Decimal("100"), t0)
    # 10 minutes later: outside the 5 minute window
    later = t0 + 10 * 60
    tracker.on_fill(decimal.Decimal("30"), later)
    assert tracker.get_filled_quote_value_in_window(later) == decimal.Decimal("30")


async def test_register_fill_for_rate_breaker_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # disabled (0) by default: same convention as the volatility guard / inventory skew
        assert producer.max_fill_rate_multiplier == decimal.Decimal("0")
        assert producer._buy_fill_rate_tracker is None
        producer._register_fill_for_rate_breaker(
            trading_enums.TradeOrderSide.BUY, decimal.Decimal("1000"), decimal.Decimal("1000")
        )
        assert producer._is_fill_rate_breaker_active(trading_enums.TradeOrderSide.BUY) is False


async def test_register_fill_for_rate_breaker_triggers_on_burst():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_fill_rate_multiplier = decimal.Decimal("3")
        producer.fill_rate_cooldown_seconds = 900
        producer._buy_fill_rate_tracker = market_making_trading.SideFillRateTracker(5)
        producer._sell_fill_rate_tracker = market_making_trading.SideFillRateTracker(5)
        producer.symbol_trading_config[producer.trading_mode.TOTAL_LIQUIDITY_QUOTE_AMOUNT] = 100
        assert producer._get_side_target_liquidity(trading_enums.TradeOrderSide.BUY) == decimal.Decimal("100")
        assert producer._is_fill_rate_breaker_active(trading_enums.TradeOrderSide.BUY) is False
        # one big fill: 400 filled quote value > 3x the 100 target liquidity
        producer._register_fill_for_rate_breaker(
            trading_enums.TradeOrderSide.BUY, decimal.Decimal("4"), decimal.Decimal("100")
        )
        assert producer._is_fill_rate_breaker_active(trading_enums.TradeOrderSide.BUY) is True
        # the other side is unaffected
        assert producer._is_fill_rate_breaker_active(trading_enums.TradeOrderSide.SELL) is False


async def test_register_fill_for_rate_breaker_does_not_trigger_below_threshold():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_fill_rate_multiplier = decimal.Decimal("3")
        producer._buy_fill_rate_tracker = market_making_trading.SideFillRateTracker(5)
        producer.symbol_trading_config[producer.trading_mode.TOTAL_LIQUIDITY_QUOTE_AMOUNT] = 100
        # 200 filled quote value: below the 300 (3x100) threshold
        producer._register_fill_for_rate_breaker(
            trading_enums.TradeOrderSide.BUY, decimal.Decimal("2"), decimal.Decimal("100")
        )
        assert producer._is_fill_rate_breaker_active(trading_enums.TradeOrderSide.BUY) is False


async def test_fill_rate_breaker_cooldown_expires():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        current_time = exchange_manager.exchange.get_exchange_current_time()
        side = trading_enums.TradeOrderSide.BUY
        producer._fill_rate_cooldown_until_by_side[side] = current_time - 1
        assert producer._is_fill_rate_breaker_active(side) is False
        # expired entries are cleaned up, not just reported inactive
        assert side not in producer._fill_rate_cooldown_until_by_side

        producer._fill_rate_cooldown_until_by_side[side] = current_time + 10_000
        assert producer._is_fill_rate_breaker_active(side) is True


async def test_handle_market_making_orders_pauses_side_on_fill_rate_breaker():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        producer._fill_rate_cooldown_until_by_side[trading_enums.TradeOrderSide.BUY] = (
            exchange_manager.exchange.get_exchange_current_time() + 10_000
        )
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ), mock.patch.object(
            producer.trading_mode, "get_order_book_distribution",
            mock.Mock(side_effect=producer.trading_mode.get_order_book_distribution)
        ) as get_distribution_mock:
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            get_distribution_mock.assert_called_once_with(
                producer.symbol_trading_config,
                spread_multiplier=decimal.Decimal("1"),
                bid_volume_scale=decimal.Decimal("1"),
                ask_volume_scale=decimal.Decimal("1"),
                bids_count_override=0,
                asks_count_override=None,
            )
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # bids are paused: only asks got created
            assert open_orders
            assert all(o.side == trading_enums.TradeOrderSide.SELL for o in open_orders)


async def test_handle_market_making_orders_cancels_existing_orders_when_breaker_triggers():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ):
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            buy_orders = [o for o in open_orders if o.side == trading_enums.TradeOrderSide.BUY]
            assert len(buy_orders) == 5

            # now trigger the breaker on BUY
            producer._fill_rate_cooldown_until_by_side[trading_enums.TradeOrderSide.BUY] = (
                exchange_manager.exchange.get_exchange_current_time() + 10_000
            )
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price_2", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # all previously-open buy orders got cancelled; only sells remain
            assert open_orders
            assert all(o.side == trading_enums.TradeOrderSide.SELL for o in open_orders)


async def test_pending_relist_does_not_override_sell_side_fill_rate_breaker():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        # a recent buy fill left inventory pending relist...
        producer._pending_relist_base_amount = decimal.Decimal("1")
        # ...but the sell side is currently breaker-paused (eg. an abnormal sell fill burst) --
        # confirmed live: _apply_pending_relist used to unconditionally inject/bump a sell
        # CreateOrderAction every cycle regardless of this, completely defeating the breaker's pause
        producer._fill_rate_cooldown_until_by_side[trading_enums.TradeOrderSide.SELL] = (
            exchange_manager.exchange.get_exchange_current_time() + 10_000
        )
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ):
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # sells are paused: only buys got created, no relist-injected sell either
            assert open_orders
            assert all(o.side == trading_enums.TradeOrderSide.BUY for o in open_orders)
        # the guarantee isn't dropped: it's preserved to be honored once the pause lifts
        assert producer._pending_relist_base_amount == decimal.Decimal("1")


# --- cap ideal orders to available funds (guaranteed-relist edge case fix) ---

def _make_book_order(side, price, amount):
    return order_book_distribution.BookOrderData(
        price=decimal.Decimal(str(price)), amount=decimal.Decimal(str(amount)), side=side
    )


async def test_cap_ideal_orders_keeps_full_size_when_within_budget():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        asks = [
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1000", "1"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1010", "1"),
        ]
        producer._cap_ideal_orders_to_available_funds(
            asks, available_base=decimal.Decimal("5"), available_quote=decimal.Decimal("0")
        )
        assert [a.amount for a in asks] == [decimal.Decimal("1"), decimal.Decimal("1")]


async def test_cap_ideal_orders_clips_the_order_that_exceeds_available_and_zeroes_the_rest():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # this is exactly the bug scenario: 3 asks each individually sized above what's actually
        # held (973.77 available, each ask wants 974.42) -- previously all 3 got rejected by the
        # exchange, leaving the just-bought inventory completely unlisted
        asks = [
            _make_book_order(trading_enums.TradeOrderSide.SELL, "0.2057", "974.42"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "0.2065", "974.42"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "0.2073", "974.42"),
        ]
        producer._cap_ideal_orders_to_available_funds(
            asks, available_base=decimal.Decimal("973.77"), available_quote=decimal.Decimal("0")
        )
        # closest-to-price ask is clipped down to exactly what's available instead of being rejected
        assert asks[0].amount == decimal.Decimal("973.77")
        # anything beyond available funds is zeroed rather than sent to the exchange to be rejected
        assert asks[1].amount == decimal.Decimal("0")
        assert asks[2].amount == decimal.Decimal("0")


async def test_cap_ideal_orders_fits_several_orders_within_budget():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        asks = [
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1000", "2"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1010", "2"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1020", "2"),
        ]
        # enough for the first 2 asks in full (4) plus half of the 3rd (1 of 2)
        producer._cap_ideal_orders_to_available_funds(
            asks, available_base=decimal.Decimal("5"), available_quote=decimal.Decimal("0")
        )
        assert asks[0].amount == decimal.Decimal("2")
        assert asks[1].amount == decimal.Decimal("2")
        assert asks[2].amount == decimal.Decimal("1")


async def test_cap_ideal_orders_caps_buy_side_using_quote_and_price():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        bids = [
            _make_book_order(trading_enums.TradeOrderSide.BUY, "1000", "1"),
            _make_book_order(trading_enums.TradeOrderSide.BUY, "990", "1"),
        ]
        # only 500 USDT available: first bid (cost 1000) doesn't fully fit, clipped to 500/1000 = 0.5
        producer._cap_ideal_orders_to_available_funds(
            bids, available_base=decimal.Decimal("0"), available_quote=decimal.Decimal("500")
        )
        assert bids[0].amount == decimal.Decimal("0.5")
        assert bids[1].amount == decimal.Decimal("0")


async def test_cap_ideal_orders_zero_available_zeroes_everything():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        asks = [_make_book_order(trading_enums.TradeOrderSide.SELL, "1000", "1")]
        producer._cap_ideal_orders_to_available_funds(
            asks, available_base=decimal.Decimal("0"), available_quote=decimal.Decimal("0")
        )
        assert asks[0].amount == decimal.Decimal("0")


async def test_handle_market_making_orders_caps_missing_all_asks_to_available_base():
    symbol = "BTC/USDT"
    async with _get_tools(symbol, additional_portfolio={"BTC": 0}) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ):
            # no BTC at all: bids can be created (using USDT), but every ask should get capped to 0
            # instead of being sent to the exchange and rejected
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
        open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
        assert open_orders
        assert all(o.side == trading_enums.TradeOrderSide.BUY for o in open_orders)


# --- reference price smoothing ---

def test_reference_price_smoother_median_odd_sample_count():
    smoother = market_making_trading.ReferencePriceSmoother(window_seconds=60)
    t0 = 1_000_000.0
    smoother.on_new_price(decimal.Decimal("100"), t0)
    smoother.on_new_price(decimal.Decimal("110"), t0 + 1)
    result = smoother.on_new_price(decimal.Decimal("105"), t0 + 2)
    assert result == decimal.Decimal("105")


def test_reference_price_smoother_median_even_sample_count():
    smoother = market_making_trading.ReferencePriceSmoother(window_seconds=60)
    t0 = 1_000_000.0
    smoother.on_new_price(decimal.Decimal("100"), t0)
    result = smoother.on_new_price(decimal.Decimal("110"), t0 + 1)
    # even count: average of the 2 middle (here: only) values
    assert result == decimal.Decimal("105")


def test_reference_price_smoother_outvotes_a_single_spike():
    smoother = market_making_trading.ReferencePriceSmoother(window_seconds=60)
    t0 = 1_000_000.0
    smoother.on_new_price(decimal.Decimal("100"), t0)
    smoother.on_new_price(decimal.Decimal("100"), t0 + 1)
    # a pump-style spike: single extreme print shouldn't drag the median far
    result = smoother.on_new_price(decimal.Decimal("200"), t0 + 2)
    assert result == decimal.Decimal("100")


def test_reference_price_smoother_evicts_samples_outside_window():
    smoother = market_making_trading.ReferencePriceSmoother(window_seconds=60)
    t0 = 1_000_000.0
    smoother.on_new_price(decimal.Decimal("100"), t0)
    # 61s later: the first (spike-causing) sample should already be evicted
    result = smoother.on_new_price(decimal.Decimal("300"), t0 + 61)
    assert result == decimal.Decimal("300")


async def test_reference_price_smoothing_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        # disabled (None) by default: same convention as the volatility guard / inventory skew
        assert producer._reference_price_smoother is None


async def test_get_reference_price_uses_smoothed_median_when_enabled():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer._reference_price_smoother = market_making_trading.ReferencePriceSmoother(window_seconds=3600)
        # bypass the multi-exchange registration/lookup plumbing (exercised by
        # test_register_on_reference_exchanges_if_required already) to isolate the smoothing behavior
        prices = [decimal.Decimal("1000"), decimal.Decimal("1000"), decimal.Decimal("2000")]
        with mock.patch.object(
            producer, "_register_on_reference_exchanges_if_required", mock.AsyncMock(return_value=True)
        ), mock.patch.object(
            market_making_trading.trading_api, "get_all_exchange_ids_with_same_matrix_id",
            mock.Mock(return_value=[exchange_manager.id])
        ), mock.patch.object(
            market_making_trading.trading_api, "get_exchange_manager_from_exchange_id",
            mock.Mock(return_value=exchange_manager)
        ), mock.patch.object(
            market_making_trading.trading_personal_data, "get_potentially_outdated_price",
            mock.Mock(side_effect=lambda *_args, **_kwargs: (prices.pop(0), True))
        ):
            assert await producer._get_reference_price() == decimal.Decimal("1000")
            assert await producer._get_reference_price() == decimal.Decimal("1000")
            # a pump-style spike on the raw mark price should be outvoted by the 2 prior samples
            # (median of [1000, 1000, 2000] = 1000) rather than immediately used to quote against
            smoothed = await producer._get_reference_price()
            assert smoothed == decimal.Decimal("1000")


# --- round-trip guard ---

async def test_round_trip_guard_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        assert producer.round_trip_guard_seconds == 0
        bids = [_make_book_order(trading_enums.TradeOrderSide.BUY, "1000", "1")]
        ideal_distribution = types.SimpleNamespace(bids=bids, asks=[])
        producer._record_fill_for_round_trip_guard(trading_enums.TradeOrderSide.SELL, decimal.Decimal("900"))
        assert producer._last_fill_price_by_side == {}
        producer._apply_round_trip_guard(ideal_distribution)
        assert bids[0].price == decimal.Decimal("1000")


async def test_record_fill_for_round_trip_guard_records_price_and_time():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.round_trip_guard_seconds = 60
        producer._record_fill_for_round_trip_guard(trading_enums.TradeOrderSide.SELL, decimal.Decimal("1000"))
        price, recorded_at = producer._last_fill_price_by_side[trading_enums.TradeOrderSide.SELL]
        assert price == decimal.Decimal("1000")
        assert recorded_at == exchange_manager.exchange.get_exchange_current_time()


async def test_round_trip_guard_clamps_bid_above_last_sell_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.round_trip_guard_seconds = 60
        # min_spread is 0.1% (ratio 0.001) per _get_mm_config: ceiling = 1000 * (1 - 0.001) = 999
        producer._last_fill_price_by_side[trading_enums.TradeOrderSide.SELL] = (
            decimal.Decimal("1000"), exchange_manager.exchange.get_exchange_current_time()
        )
        bids = [
            _make_book_order(trading_enums.TradeOrderSide.BUY, "999.5", "1"),
            _make_book_order(trading_enums.TradeOrderSide.BUY, "990", "1"),
        ]
        ideal_distribution = types.SimpleNamespace(bids=bids, asks=[])
        producer._apply_round_trip_guard(ideal_distribution)
        assert bids[0].price == decimal.Decimal("999")
        # already below the ceiling: left untouched
        assert bids[1].price == decimal.Decimal("990")


async def test_round_trip_guard_clamps_ask_below_last_buy_fill():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.round_trip_guard_seconds = 60
        # floor = 1000 * (1 + 0.001) = 1001
        producer._last_fill_price_by_side[trading_enums.TradeOrderSide.BUY] = (
            decimal.Decimal("1000"), exchange_manager.exchange.get_exchange_current_time()
        )
        asks = [
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1000.5", "1"),
            _make_book_order(trading_enums.TradeOrderSide.SELL, "1010", "1"),
        ]
        ideal_distribution = types.SimpleNamespace(bids=[], asks=asks)
        producer._apply_round_trip_guard(ideal_distribution)
        assert asks[0].price == decimal.Decimal("1001")
        assert asks[1].price == decimal.Decimal("1010")


async def test_round_trip_guard_expires_after_cooldown():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.round_trip_guard_seconds = 60
        old_time = exchange_manager.exchange.get_exchange_current_time() - 61
        producer._last_fill_price_by_side[trading_enums.TradeOrderSide.SELL] = (decimal.Decimal("1000"), old_time)
        bids = [_make_book_order(trading_enums.TradeOrderSide.BUY, "999.5", "1")]
        ideal_distribution = types.SimpleNamespace(bids=bids, asks=[])
        producer._apply_round_trip_guard(ideal_distribution)
        # cooldown expired: no clamp applied
        assert bids[0].price == decimal.Decimal("999.5")


# --- portfolio drawdown circuit breaker ---

def _set_portfolio_totals(exchange_manager, base=None, quote=None):
    # the breaker reads the exchange-synced .total balance directly (not a locally reconstructed
    # "available + reserved per open order" estimate), so tests drive it through the same field
    if base is not None:
        trading_api.get_portfolio_currency(exchange_manager, "BTC").total = base
    if quote is not None:
        trading_api.get_portfolio_currency(exchange_manager, "USDT").total = quote


async def test_portfolio_drawdown_breaker_disabled_by_default():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        assert producer.max_portfolio_drawdown_percent == decimal.Decimal("0")
        # even a huge drop must not trigger anything while disabled
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1000"))
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1000"))
        assert producer._is_drawdown_breaker_active() is False


async def test_portfolio_drawdown_breaker_tracks_high_water_mark_no_trigger():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        # value 1000 -> new high water mark
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        assert producer._portfolio_value_high_water_mark == decimal.Decimal("1000")
        # a small dip (5%, within the 10% limit) must not trigger
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("950"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        assert producer._is_drawdown_breaker_active() is False
        # high water mark stays at the peak, not the dip
        assert producer._portfolio_value_high_water_mark == decimal.Decimal("1000")


async def test_portfolio_drawdown_breaker_skips_while_portfolio_update_pending():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 0
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        assert producer._portfolio_value_high_water_mark == decimal.Decimal("1000")
        portfolio_manager = exchange_manager.exchange_personal_data.portfolio_manager
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            portfolio_manager, "has_pending_portfolio_update_events", mock.Mock(return_value=True)
        ), mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # a real 20% drop, but a fill's effect on the portfolio hasn't resolved yet: available
            # funds can be transiently understated here, so the check must be skipped entirely rather
            # than risk a false-positive permanent halt on stale/unsettled data
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is False
        # high water mark untouched by the skipped check too
        assert producer._portfolio_value_high_water_mark == decimal.Decimal("1000")

        # once the portfolio settles (no more pending events), the same drop is correctly caught
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_awaited_once()
        assert producer._is_drawdown_breaker_active() is True


async def test_portfolio_drawdown_breaker_triggers_on_breach():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 0
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # 20% drop: beyond the 10% limit
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_awaited_once()
        assert producer._is_drawdown_breaker_active() is True


async def test_portfolio_drawdown_breaker_does_not_trigger_on_transient_breach():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 60
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # 20% drop: beyond the 10% limit, but only just observed -- must not trigger yet
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is False
        assert producer._drawdown_breach_first_seen_at is not None

        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # value recovers before the confirmation window elapses: the transient breach is dropped
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is False
        assert producer._drawdown_breach_first_seen_at is None


async def test_portfolio_drawdown_breaker_triggers_once_breach_is_sustained():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 60
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # breach first observed: too soon to trigger
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is False

        # simulate the breach having been continuously observed for over the confirmation window
        producer._drawdown_breach_first_seen_at -= 61
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_awaited_once()
        assert producer._is_drawdown_breaker_active() is True


async def test_portfolio_drawdown_breaker_skips_latch_when_fresh_fetch_shows_healthy():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 0
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        # locally-tracked reading shows a 20% breach, but a fresh exchange fetch shows the account is
        # actually fine (eg. local bookkeeping desynced under heavy order replace churn) -- confirmed
        # live as a real false-positive mode, must not latch on the stale local reading alone
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            exchange_manager.exchange, "get_balance",
            mock.AsyncMock(return_value={"USDT": {"total": decimal.Decimal("1000")}, "BTC": {"total": decimal.Decimal("0")}})
        ), mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is False
        assert producer._drawdown_breach_first_seen_at is None


async def test_portfolio_drawdown_breaker_latches_when_fresh_fetch_confirms_breach():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer.drawdown_confirmation_seconds = 0
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("1000"))
        await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("800"))
        with mock.patch.object(
            exchange_manager.exchange, "get_balance",
            mock.AsyncMock(return_value={"USDT": {"total": decimal.Decimal("800")}, "BTC": {"total": decimal.Decimal("0")}})
        ), mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_awaited_once()
        assert producer._is_drawdown_breaker_active() is True


async def test_portfolio_drawdown_breaker_latches_no_auto_resume():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        producer.max_portfolio_drawdown_percent = decimal.Decimal("10")
        producer._drawdown_breaker_triggered = True
        _set_portfolio_totals(exchange_manager, base=decimal.Decimal("0"), quote=decimal.Decimal("10000"))
        with mock.patch.object(
            producer, "sent_once_critical_notification", mock.AsyncMock()
        ) as notification_mock:
            # value fully recovered: breaker must stay latched, no re-evaluation, no new notification
            await producer._check_portfolio_drawdown_breaker(decimal.Decimal("1"))
            notification_mock.assert_not_awaited()
        assert producer._is_drawdown_breaker_active() is True


async def test_handle_market_making_orders_halts_both_sides_when_drawdown_breaker_triggers():
    symbol = "BTC/USDT"
    async with _get_tools(symbol) as (producer, consumer, exchange_manager):
        price = decimal.Decimal(1000)
        with mock.patch.object(
            producer, "_get_reference_price", mock.AsyncMock(return_value=price)
        ), mock.patch.object(
            producer, "_get_daily_volume", mock.AsyncMock(return_value=(decimal.Decimal(1), decimal.Decimal(1000)))
        ):
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            assert open_orders

            producer._drawdown_breaker_triggered = True
            assert await producer._handle_market_making_orders(price, SYMBOL_MARKET, "ref_price_2", False) is True
            for _ in range(20):
                await asyncio_tools.wait_asyncio_next_cycle()
            open_orders = exchange_manager.exchange_personal_data.orders_manager.get_open_orders(symbol)
            # both sides halted: every previously-open order got cancelled, nothing new created
            assert not open_orders
