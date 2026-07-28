## MarketMakingTradingMode

A market making strategy that will maintain the configured order book on the target exchange.

### Behavior
When started, the strategy will create orders according to its configuration. It might cancel open orders when
they are incompatible.

As soon as the maintained order book becomes outdated (from a changed reference price or filled/canceled orders), 
it will be adapted to always try to reflect the configuration.

When a full order book replacement takes place, orders are canceled one by one to avoid leaving an empty book.

If an order is canceled outside of the strategy's own actions (for example manually, or by the exchange), it is
detected and immediately replaced rather than waiting for the next scheduled refresh.

The strategy will use all available funds, up to a maximum of what is necessary to cover 
2% of the pair's daily trading volume on the target exchange within the first 3% of the order book depth.

Note: The strategy does not create artificial volume by forcing market orders, it focuses on maintaining an optimized 
order book.

Realized profit and loss is tracked by matching each sell against the oldest not-yet-matched buy fill(s) it covers
(FIFO cost basis), scoped to this bot's own orders. Each sell is tagged with whatever cost-basis entries are already
available as soon as it is created, and topped up once it fills if more buys filled in the meantime (for example
when dollar-cost averaging into a position), so matching stays correct regardless of ordering. Tagging as early as
possible also lets this matching survive a bot restart. This is what populates the Profit & Loss history.

### Configuration
- Bids and asks counts define how many orders should be maintained within the book (up to 20 per side)
- Min spread is the distance (as a % of the current price) between the highest bid and lowest ask
- Max spread is the distance (as a % of the current price) between the lowest bid and highest ask
- Reference exchange is the exchange to get the current price of the traded pair from. It should be a very liquid exchange to avoid arbitrage opportunities.
- Order quote amount is a fixed size, in quote currency, for every order. When set, it takes priority over the daily volume based sizing: every order is created at exactly this size.
- Total liquidity amount is the total size, in quote currency, of all bid orders combined (mirrored on the ask side at the reference price). When order quote amount is not set, it is spread across orders according to the book shape. When order quote amount is also set, it instead caps how many fixed-size orders can be created per side (fewer full-size orders rather than shrinking them), so a side's total never exceeds this budget.
- Book shape controls how order sizes are distributed across the book: decreasing (smaller orders closer to the current price), increasing (larger orders closer to the current price) or random.
- Max base/quote budget caps how much of each currency this strategy is allowed to use, protecting the rest of the portfolio. Set to 0 for no limit.
- Max volatility %, volatility period and volatility spread multiplier implement a basic risk guard: when the reference price strays further than the configured percentage from its recent average, the spread is temporarily widened (multiplied by the spread multiplier) to reduce the risk of being adversely filled during a sharp price move. Set max volatility % to 0 to disable.

An advanced version of this market making strategy is available on [OctoBot Market Making](https://market-making.octobot.cloud?utm_source=octobot_mm&utm_medium=dk&utm_campaign=regular_open_source_content&utm_content=trading_mode_docs).
