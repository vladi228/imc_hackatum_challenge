from imcity_template import BaseBot, OrderBook, Trade, OrderRequest, Side, Order
from typing import Optional, Dict
import time
import json
import os
from threading import Thread
import requests


class TradingBot(BaseBot):
    """
    Trading bot for product "5_Flights".
    Architecture:
    1. on_orderbook() and on_trades() - collect real-time data
    2. execute_strategy() - runs in separate thread with interval
    """

    def __init__(self, cmi_url: str, username: str, password: str, config_file: str = "super_config.json"):
        super().__init__(cmi_url, username, password)
        self._orderbook_updates = 0
        self._trade_count = 0
        self._last_price: Optional[float] = None
        self._best_bid: Optional[float] = None
        self._best_ask: Optional[float] = None
        self._total_volume = 0
        self._last_api_request_time = 0.0
        self._min_request_interval = 1.0
        self._strategy_thread: Optional[Thread] = None
        self._strategy_running = False
        self._strategy_interval = 1.0
        self._bot_stopped = False
        self._our_buy_volume = 0
        self._our_sell_volume = 0
        self._our_buy_total_value = 0.0
        self._our_sell_total_value = 0.0
        self._active_orders: Dict[str, float] = {}
        self._last_orderbook: Optional[OrderBook] = None
        self._cached_position: Optional[int] = None
        self._position_cache_time: float = 0.0
        self._position_cache_ttl: float = 5.0
        self._orderbook_cache_time: float = 0.0
        self._orderbook_cache_ttl: float = 10.0
        self._session_id: str = "CRAB"
        self._load_config(config_file)

    def _load_config(self, config_file: str) -> None:
        """Load config from JSON file"""
        if not os.path.exists(config_file):
            raise FileNotFoundError(f"Config file not found: {config_file}")

        with open(config_file, 'r') as f:
            config = json.load(f)

        self.PRODUCT = config.get("PRODUCT")
        self.POSITION_LIMIT = config.get("POSITION_LIMIT")
        self.ORDER_TIMEOUT = config.get("ORDER_TIMEOUT")
        self.START_COST = config.get("START_COST")
        self.MAX_COST = config.get("MAX_COST")
        self.COST_DIFF_BUY = config.get("COST_DIFF_BUY")
        self.MAX_BUY_VOLUME = config.get("MAX_BUY_VOLUME")
        self.MAX_SELL_VOLUME = config.get("MAX_SELL_VOLUME")
        self.MIN_VOLUME_THRESHOLD = config.get("MIN_VOLUME_THRESHOLD")
        self.PRICE_DIFF_THRESHOLD = config.get("PRICE_DIFF_THRESHOLD")
        self.MAX_BUY_ORDERS = config.get("MAX_BUY_ORDERS")
        self.MAX_SELL_ORDERS = config.get("MAX_SELL_ORDERS")
        self.EQUILIBRIUM_PRICE = config.get("EQUILIBRIUM_PRICE", None)
        self.PRICE_RANGE = config.get("PRICE_RANGE", 0)
        self.BORDER_BUY_VALUE = config.get("BORDER_BUY_VALUE", 20)
        
        self.PREVIOUS_AVG_BUY_PRICE = config.get("PREVIOUS_AVG_BUY_PRICE", None)
        self.PREVIOUS_AVG_SELL_PRICE = config.get("PREVIOUS_AVG_SELL_PRICE", None)
        self.PREVIOUS_BUY_VOLUME = config.get("PREVIOUS_BUY_VOLUME", 0)
        self.PREVIOUS_SELL_VOLUME = config.get("PREVIOUS_SELL_VOLUME", 0)
        self.SUPER_THRESHOLD = config.get("SUPER_THRESHOLD", None)

        print(f"Config loaded from {config_file}")
        print(f"  Product: {self.PRODUCT}")
        print(f"  Position limit: ±{self.POSITION_LIMIT}")
        print(f"  Price range: {self.START_COST} - {self.MAX_COST}")
        print(f"  Max volumes: buy={self.MAX_BUY_VOLUME}, sell={self.MAX_SELL_VOLUME}")
        print(f"  Max orders: buy={self.MAX_BUY_ORDERS}, sell={self.MAX_SELL_ORDERS}")
        print(f"  Thin spread: min_volume={self.MIN_VOLUME_THRESHOLD}, price_diff={self.PRICE_DIFF_THRESHOLD}")
        if self.EQUILIBRIUM_PRICE is not None:
            print(
                f"  Equilibrium strategy: price={self.EQUILIBRIUM_PRICE}, range=±{self.PRICE_RANGE}, border_value={self.BORDER_BUY_VALUE}")
        if self.SUPER_THRESHOLD is not None:
            print(f"  Super threshold: {self.SUPER_THRESHOLD} (bot will stop if avg_sell - avg_buy < threshold)")
            if self.PREVIOUS_AVG_BUY_PRICE is not None and self.PREVIOUS_AVG_SELL_PRICE is not None:
                print(f"  Previous stats: buy_vol={self.PREVIOUS_BUY_VOLUME}, avg_buy={self.PREVIOUS_AVG_BUY_PRICE:.2f}, "
                      f"sell_vol={self.PREVIOUS_SELL_VOLUME}, avg_sell={self.PREVIOUS_AVG_SELL_PRICE:.2f}")

    def on_orderbook(self, orderbook: OrderBook) -> None:
        """Orderbook handler (compatibility only, using pull model via request_orderbook)"""
        pass

    def request_orderbook(self, product: str) -> Optional[OrderBook]:
        """Request orderbook via API (max once per 10 seconds per product)"""
        current_time = time.time()

        if current_time - self._orderbook_cache_time < self._orderbook_cache_ttl:
            if self._last_orderbook and self._last_orderbook.product == product:
                return self._last_orderbook

        self._check_api_rate_limit()

        url = f"{self._cmi_url.rstrip('/')}/api/product/{product}/order-book/current-user?sessionId={self._session_id}"

        try:
            response = requests.get(url, headers=self._get_headers())

            if response.status_code == 200:
                try:
                    data = response.json()
                except json.JSONDecodeError as e:
                    print(f"ERROR: Failed to parse JSON: {e}")
                    return None

                if not isinstance(data, dict):
                    print(f"ERROR: Expected dict, got {type(data)}")
                    return None

                buy_data = data.get("buyOrders") or data.get("buy")
                sell_data = data.get("sellOrders") or data.get("sell")
                product_symbol = data.get("productsymbol") or data.get("product")

                if not product_symbol:
                    product_symbol = product

                if not buy_data or not sell_data:
                    print(f"ERROR: Missing buy/sell data in response")
                    return None
                if isinstance(buy_data, dict):
                    buy_orders_count = len(buy_data)
                elif isinstance(buy_data, list):
                    buy_orders_count = len(buy_data)
                else:
                    buy_orders_count = 0

                if isinstance(sell_data, dict):
                    sell_orders_count = len(sell_data)
                elif isinstance(sell_data, list):
                    sell_orders_count = len(sell_data)
                else:
                    sell_orders_count = 0

                print(f"Orderbook: {len(buy_data) if isinstance(buy_data, (dict, list)) else 0} buy, {len(sell_data) if isinstance(sell_data, (dict, list)) else 0} sell")

                try:
                    if isinstance(buy_data, dict):
                        buy_orders = sorted(
                            [
                                Order(
                                    price=float(price),
                                    volume=volumes.get("marketVolume", 0),
                                    own_volume=volumes.get("userVolume", 0),
                                )
                                for price, volumes in buy_data.items()
                            ],
                            key=lambda o: -o.price,
                        )
                    elif isinstance(buy_data, list):
                        buy_orders = sorted(
                            [
                                Order(
                                    price=float(order.get("price", 0)),
                                    volume=order.get("volume", 0),
                                    own_volume=order.get("ownVolume", order.get("own_volume", 0)),
                                )
                                for order in buy_data
                            ],
                            key=lambda o: -o.price,
                        )
                    else:
                        print(f"ERROR: Unexpected buy_data type: {type(buy_data)}")
                        return None

                    if isinstance(sell_data, dict):
                        sell_orders = sorted(
                            [
                                Order(
                                    price=float(price),
                                    volume=volumes.get("marketVolume", 0),
                                    own_volume=volumes.get("userVolume", 0),
                                )
                                for price, volumes in sell_data.items()
                            ],
                            key=lambda o: o.price,
                        )
                    elif isinstance(sell_data, list):
                        sell_orders = sorted(
                            [
                                Order(
                                    price=float(order.get("price", 0)),
                                    volume=order.get("volume", 0),
                                    own_volume=order.get("ownVolume", order.get("own_volume", 0)),
                                )
                                for order in sell_data
                            ],
                            key=lambda o: o.price,
                        )
                    else:
                        print(f"ERROR: Unexpected sell_data type: {type(sell_data)}")
                        return None
                except (ValueError, KeyError, TypeError) as e:
                    print(f"ERROR: Failed to parse orderbook: {e}")
                    return None

                try:
                    orderbook = OrderBook(
                        product=product_symbol,
                        tick_size=data.get("tickSize", 1.0),
                        buy_orders=buy_orders,
                        sell_orders=sell_orders,
                    )
                except Exception as e:
                    print(f"ERROR: Failed to create OrderBook object: {e}")
                    print(f"Product: {data.get('productsymbol', product)}")
                    print(f"Buy orders count: {len(buy_orders)}, Sell orders count: {len(sell_orders)}")
                    return None

                self._orderbook_cache_time = current_time
                self._last_orderbook = orderbook
                self._process_orderbook(orderbook)

                return orderbook
            else:
                print(f"ERROR: Failed to get orderbook - HTTP {response.status_code}")
                print(f"Response headers: {dict(response.headers)}")
                print(f"Response content: {response.text[:500]}")
                return None
        except requests.exceptions.RequestException as e:
            print(f"ERROR: Request exception when getting orderbook: {e}")
            return None
        except Exception as e:
            print(f"ERROR: Unexpected error requesting orderbook: {e}")
            import traceback
            traceback.print_exc()
            return None

    def _process_orderbook(self, orderbook: OrderBook) -> None:
        """Process orderbook, ignore own orders"""
        if orderbook.product != self.PRODUCT:
            return

        self._orderbook_updates += 1
        if self._orderbook_updates % 10 == 0:
            print(f"Orderbook updates: {self._orderbook_updates}")

        market_buy_orders = [o for o in orderbook.buy_orders if o.own_volume == 0]
        market_sell_orders = [o for o in orderbook.sell_orders if o.own_volume == 0]

        if market_buy_orders:
            self._best_bid = market_buy_orders[0].price
        else:
            self._best_bid = None

        if market_sell_orders:
            self._best_ask = market_sell_orders[0].price
        else:
            self._best_ask = None

        self._last_orderbook = orderbook

    def on_trades(self, trade) -> None:
        """Process executed trades, track our buy/sell volumes and prices"""
        trades = trade if isinstance(trade, list) else [trade]

        for t in trades:
            if isinstance(t, dict):
                product = t.get('product', '')
                price = t.get('price', 0)
                volume = t.get('volume', 0)
                buyer = t.get('buyer', '')
                seller = t.get('seller', '')
            else:
                product = t.product
                price = t.price
                volume = t.volume
                buyer = t.buyer
                seller = t.seller

            if product != self.PRODUCT:
                continue

            self._trade_count += 1
            self._last_price = price
            self._total_volume += volume

            if buyer == self.username:
                self._our_buy_volume += volume
                self._our_buy_total_value += price * volume

            if seller == self.username:
                self._our_sell_volume += volume
                self._our_sell_total_value += price * volume

    def print_statistics(self) -> None:
        """Print statistics for product"""
        print("\n" + "=" * 50)
        print(f"STATISTICS - {self.PRODUCT}")
        print("=" * 50)

        if self._orderbook_updates == 0:
            print("No data yet...")
            print("=" * 50 + "\n")
            return

        print(f"\nProduct: {self.PRODUCT}")
        print(f"  Orderbook updates: {self._orderbook_updates}")
        print(f"  Trades: {self._trade_count}")

        if self._last_price is not None:
            print(f"  Last price: {self._last_price}")

        if self._best_bid is not None and self._best_ask is not None:
            spread = self._best_ask - self._best_bid
            mid = (self._best_bid + self._best_ask) / 2
            print(f"  Best bid: {self._best_bid}")
            print(f"  Best ask: {self._best_ask}")
            print(f"  Spread: {spread:.2f}")
            print(f"  Mid price: {mid:.2f}")

        print(f"  Total volume: {self._total_volume}")

        position = self.get_net_position()
        print(f"  Current position: {position}")
        print(f"  Position limit: ±{self.POSITION_LIMIT}")
        if abs(position) >= self.POSITION_LIMIT * 0.9:
            print(f"  WARNING: Position near limit")

        if self._our_buy_volume > 0:
            avg_buy_price = self._our_buy_total_value / self._our_buy_volume
            print(f"  Our buy volume: {self._our_buy_volume}")
            print(f"  Our avg buy price: {avg_buy_price:.2f}")
        else:
            print(f"  Our buy volume: 0")

        if self._our_sell_volume > 0:
            avg_sell_price = self._our_sell_total_value / self._our_sell_volume
            print(f"  Our sell volume: {self._our_sell_volume}")
            print(f"  Our avg sell price: {avg_sell_price:.2f}")
        else:
            print(f"  Our sell volume: 0")
        
        if self.SUPER_THRESHOLD is not None:
            overall_avg_buy = self.get_overall_avg_buy_price()
            overall_avg_sell = self.get_overall_avg_sell_price()
            if overall_avg_buy is not None and overall_avg_sell is not None:
                price_diff = overall_avg_sell - overall_avg_buy
                print(f"\n  Overall (current + previous):")
                print(f"  Buy vol: {self._our_buy_volume + self.PREVIOUS_BUY_VOLUME}, avg: {overall_avg_buy:.2f}")
                print(f"  Sell vol: {self._our_sell_volume + self.PREVIOUS_SELL_VOLUME}, avg: {overall_avg_sell:.2f}")
                print(f"  Spread: {price_diff:.2f}, threshold: {self.SUPER_THRESHOLD}")
                if price_diff < self.SUPER_THRESHOLD:
                    print(f"  WARNING: Threshold reached, bot should stop")
        if self._last_orderbook:
            print(f"\n  Top 3 Buy Orders:")
            top_buy = self._last_orderbook.buy_orders[:3]
            if top_buy:
                for i, order in enumerate(top_buy, 1):
                    own_marker = " (OUR)" if order.own_volume > 0 else ""
                    print(
                        f"    {i}. Price: {order.price:.2f}, Volume: {order.volume}, Own: {order.own_volume}{own_marker}")
            else:
                print(f"    No buy orders")

            print(f"\n  Top 3 Sell Orders:")
            top_sell = self._last_orderbook.sell_orders[:3]
            if top_sell:
                for i, order in enumerate(top_sell, 1):
                    own_marker = " (OUR)" if order.own_volume > 0 else ""
                    print(
                        f"    {i}. Price: {order.price:.2f}, Volume: {order.volume}, Own: {order.own_volume}{own_marker}")
            else:
                print(f"    No sell orders")

        print("\n" + "=" * 50 + "\n")

    def _check_api_rate_limit(self) -> None:
        current_time = time.time()
        time_since_last = current_time - self._last_api_request_time
        if time_since_last < self._min_request_interval:
            time.sleep(self._min_request_interval - time_since_last)
        self._last_api_request_time = time.time()

    def get_net_position(self, force_refresh: bool = False) -> int:
        """Get net position with caching"""
        current_time = time.time()
        if not force_refresh and self._cached_position is not None:
            if current_time - self._position_cache_time < self._position_cache_ttl:
                return self._cached_position

        positions = self.request_net_positions()
        self._cached_position = positions.get(self.PRODUCT, 0) if positions else 0
        self._position_cache_time = current_time
        return self._cached_position

    def check_position_limit(self, additional_volume: int = 0) -> bool:
        """Check position limit"""
        current_position = self.get_net_position()
        return abs(current_position + additional_volume) <= self.POSITION_LIMIT

    def get_available_buy_volume(self) -> int:
        """Available buy volume (position < limit)"""
        position = self.get_net_position()
        return max(0, self.POSITION_LIMIT - position)

    def get_available_sell_volume(self) -> int:
        """Available sell volume (including short, |position| <= limit)"""
        position = self.get_net_position()
        return max(0, self.POSITION_LIMIT + position)

    def get_avg_buy_price(self) -> Optional[float]:
        """Get average buy price (only executed trades)"""
        if self._our_buy_volume > 0:
            return self._our_buy_total_value / self._our_buy_volume
        return None

    def get_avg_sell_price(self) -> Optional[float]:
        """Get average sell price (only executed trades)"""
        if self._our_sell_volume > 0:
            return self._our_sell_total_value / self._our_sell_volume
        return None
    
    def get_overall_avg_buy_price(self) -> Optional[float]:
        """Get overall average buy price (current + previous executed trades)"""
        total_volume = self._our_buy_volume + self.PREVIOUS_BUY_VOLUME
        if total_volume == 0:
            return None
        
        current_value = self._our_buy_total_value
        previous_value = 0.0
        if self.PREVIOUS_AVG_BUY_PRICE is not None and self.PREVIOUS_BUY_VOLUME > 0:
            previous_value = self.PREVIOUS_AVG_BUY_PRICE * self.PREVIOUS_BUY_VOLUME
        
        total_value = current_value + previous_value
        return total_value / total_volume
    
    def get_overall_avg_sell_price(self) -> Optional[float]:
        """Get overall average sell price (current + previous executed trades)"""
        total_volume = self._our_sell_volume + self.PREVIOUS_SELL_VOLUME
        if total_volume == 0:
            return None
        
        current_value = self._our_sell_total_value
        previous_value = 0.0
        if self.PREVIOUS_AVG_SELL_PRICE is not None and self.PREVIOUS_SELL_VOLUME > 0:
            previous_value = self.PREVIOUS_AVG_SELL_PRICE * self.PREVIOUS_SELL_VOLUME
        
        total_value = current_value + previous_value
        return total_value / total_volume

    def send_order(self, order_request: OrderRequest) -> Optional:
        """Send order with rate limiting"""
        self._check_api_rate_limit()
        response = super().send_order(order_request)
        if response:
            self._active_orders[response.id] = time.time()
        return response

    def request_all_orders(self) -> Optional:
        self._check_api_rate_limit()
        return super().request_all_orders()

    def request_net_positions(self) -> Optional:
        self._check_api_rate_limit()
        return super().request_net_positions()

    def cancel_order_by_id(self, order_id: str) -> Optional:
        self._check_api_rate_limit()
        return super().cancel_order_by_id(order_id)

    def execute_strategy(self) -> None:
        """
        Main strategy logic:
        1. Check SUPER_THRESHOLD (if set) - stop bot if reached
        2. Request orderbook via API (max once per 10 seconds)
        3. Cancel old orders (>10 sec)
        4. Cancel buy orders if market has higher price
        5. Place orders within spread between best_bid and best_ask
        6. Can sell short, main constraint: |position| <= 200
        """
        if self.SUPER_THRESHOLD is not None and not self._bot_stopped:
            overall_avg_buy = self.get_overall_avg_buy_price()
            overall_avg_sell = self.get_overall_avg_sell_price()
            
            if overall_avg_buy is not None and overall_avg_sell is not None:
                price_diff = overall_avg_sell - overall_avg_buy
                if price_diff < self.SUPER_THRESHOLD:
                    print(f"\n{'='*50}")
                    print(f"SUPER_THRESHOLD reached!")
                    print(f"Overall avg buy price: {overall_avg_buy:.2f}")
                    print(f"Overall avg sell price: {overall_avg_sell:.2f}")
                    print(f"Price difference: {price_diff:.2f}")
                    print(f"Threshold: {self.SUPER_THRESHOLD}")
                    print(f"Stopping bot...")
                    print(f"{'='*50}\n")
                    self._bot_stopped = True
                    self.stop_strategy()
                    return
        
        if self._bot_stopped:
            return
        
        current_time = time.time()
        self.request_orderbook(self.PRODUCT)

        active_orders = self.request_all_orders() or []
        flights_orders = [o for o in active_orders if o.get("product") == self.PRODUCT]
        buy_orders = [o for o in flights_orders if o.get("side") == "BUY"]
        sell_orders = [o for o in flights_orders if o.get("side") == "SELL"]

        current_order_ids = {o.get("id") for o in flights_orders}
        for order_id in list(self._active_orders.keys()):
            if order_id not in current_order_ids:
                del self._active_orders[order_id]

        for order_id, order_time in list(self._active_orders.items()):
            if current_time - order_time > self.ORDER_TIMEOUT:
                self.cancel_order_by_id(order_id)
                del self._active_orders[order_id]
                print(f"Cancelled old order: {order_id}")

        if self._best_bid is not None and buy_orders:
            for buy_order in buy_orders:
                our_price = buy_order.get("price", 0)
                if self._best_bid > our_price:
                    order_id = buy_order.get("id")
                    if order_id:
                        self.cancel_order_by_id(order_id)
                        if order_id in self._active_orders:
                            del self._active_orders[order_id]
                        print(f"Cancelled buy order {order_id}: market bid {self._best_bid} > our price {our_price}")
                        break

        avg_buy_price = self.get_avg_buy_price()
        avg_sell_price = self.get_avg_sell_price()

        if avg_buy_price is not None and sell_orders:
            for sell_order in sell_orders:
                our_price = sell_order.get("price", 0)
                if our_price <= avg_buy_price:
                    order_id = sell_order.get("id")
                    if order_id:
                        self.cancel_order_by_id(order_id)
                        if order_id in self._active_orders:
                            del self._active_orders[order_id]
                        print(f"Cancelled sell order {order_id}: price {our_price} <= avg buy {avg_buy_price:.2f}")

        if avg_sell_price is not None and buy_orders:
            for buy_order in buy_orders:
                our_price = buy_order.get("price", 0)
                if our_price >= avg_sell_price:
                    order_id = buy_order.get("id")
                    if order_id:
                        self.cancel_order_by_id(order_id)
                        if order_id in self._active_orders:
                            del self._active_orders[order_id]
                        print(f"Cancelled buy order {order_id}: price {our_price} >= avg sell {avg_sell_price:.2f}")

        if buy_orders and sell_orders:
            best_our_buy = max(buy_orders, key=lambda o: o.get("price", 0))
            best_our_buy_price = best_our_buy.get("price", 0)
            best_our_buy_id = best_our_buy.get("id")

            best_our_sell = min(sell_orders, key=lambda o: o.get("price", float('inf')))
            best_our_sell_price = best_our_sell.get("price", 0)
            best_our_sell_id = best_our_sell.get("id")

            if best_our_sell_price - best_our_buy_price == 1:
                if best_our_buy_id:
                    self.cancel_order_by_id(best_our_buy_id)
                    if best_our_buy_id in self._active_orders:
                        del self._active_orders[best_our_buy_id]
                    print(f"Cancelled buy order {best_our_buy_id}: spread=1 with sell (price {best_our_buy_price})")

                if best_our_sell_id:
                    self.cancel_order_by_id(best_our_sell_id)
                    if best_our_sell_id in self._active_orders:
                        del self._active_orders[best_our_sell_id]
                    print(f"Cancelled sell order {best_our_sell_id}: spread=1 with buy (price {best_our_sell_price})")

        flights_orders = [o for o in flights_orders if o.get("id") in current_order_ids]
        buy_orders = [o for o in buy_orders if o.get("id") in current_order_ids]
        sell_orders = [o for o in sell_orders if o.get("id") in current_order_ids]

        position = self.get_net_position()
        avg_buy_price = self.get_avg_buy_price()
        avg_sell_price = self.get_avg_sell_price()
        orders_to_send = []

        price_out_of_equilibrium = False
        if self.EQUILIBRIUM_PRICE is not None and self.PRICE_RANGE > 0:
            current_price = None
            if self._best_bid is not None and self._best_ask is not None:
                current_price = (self._best_bid + self._best_ask) / 2
            elif self._last_price is not None:
                current_price = self._last_price

            if current_price is not None:
                lower_bound = self.EQUILIBRIUM_PRICE - self.PRICE_RANGE
                upper_bound = self.EQUILIBRIUM_PRICE + self.PRICE_RANGE

                if current_price < lower_bound:
                    if position < self.POSITION_LIMIT and len(buy_orders) < self.MAX_BUY_ORDERS:
                        buy_price = self._best_bid if self._best_bid is not None else lower_bound
                        buy_price = max(self.START_COST, min(buy_price, self.MAX_COST))

                        if avg_sell_price is None or buy_price < avg_sell_price:
                            available_buy = min(self.POSITION_LIMIT - position, self.BORDER_BUY_VALUE)
                            if available_buy > 0:
                                buy_volume = min(available_buy, self.MAX_BUY_VOLUME)
                                order = OrderRequest(
                                    product=self.PRODUCT,
                                    price=buy_price,
                                    side=Side.BUY,
                                    volume=buy_volume
                                )
                                orders_to_send.append(order)
                                print(f"Equilibrium: price {current_price:.2f} < {lower_bound:.2f}, buy {buy_volume} @ {buy_price}")
                                price_out_of_equilibrium = True

                elif current_price > upper_bound:
                    if position > -self.POSITION_LIMIT and len(sell_orders) < self.MAX_SELL_ORDERS:
                        sell_price = self._best_ask if self._best_ask is not None else upper_bound
                        sell_price = max(self.START_COST, min(sell_price, self.MAX_COST))

                        if avg_buy_price is None or sell_price > avg_buy_price:
                            available_sell = min(self.POSITION_LIMIT + position, self.BORDER_BUY_VALUE)
                            if available_sell > 0:
                                sell_volume = min(available_sell, self.MAX_SELL_VOLUME)
                                order = OrderRequest(
                                    product=self.PRODUCT,
                                    price=sell_price,
                                    side=Side.SELL,
                                    volume=sell_volume
                                )
                                orders_to_send.append(order)
                                print(f"Equilibrium: price {current_price:.2f} > {upper_bound:.2f}, sell {sell_volume} @ {sell_price}")
                                price_out_of_equilibrium = True

        if price_out_of_equilibrium and orders_to_send:
            self._check_api_rate_limit()
            responses = self.send_mass_orders(orders_to_send)
            for i, response in enumerate(responses):
                if response:
                    order = orders_to_send[i]
                    print(f"Equilibrium: placed {order.side} {order.volume} @ {order.price}")
            return

        if self._best_bid is not None and self._best_ask is not None:
            spread = self._best_ask - self._best_bid
            if spread <= 1 and self._last_orderbook:
                thin_spread_orders = self._handle_thin_spread(buy_orders, sell_orders, position, avg_buy_price,
                                                              avg_sell_price)
                if thin_spread_orders:
                    orders_to_send.extend(thin_spread_orders)
                    if orders_to_send:
                        self._check_api_rate_limit()
                        responses = self.send_mass_orders(orders_to_send)
                        for i, response in enumerate(responses):
                            if response:
                                order = orders_to_send[i]
                                print(f"Thin spread: placed {order.side} {order.volume} @ {order.price}")
                        position = self.get_net_position()
                        orders_to_send = []

        our_best_buy_price = None
        our_best_sell_price = None
        if buy_orders:
            our_best_buy_price = max(o.get("price", 0) for o in buy_orders)
        if sell_orders:
            our_best_sell_price = min(o.get("price", float('inf')) for o in sell_orders)

        market_best_bid = self._best_bid
        market_best_ask = self._best_ask

        if our_best_buy_price is not None and market_best_bid is not None:
            if our_best_buy_price >= market_best_bid:
                market_best_bid = None

        if our_best_sell_price is not None and market_best_ask is not None:
            if our_best_sell_price <= market_best_ask:
                market_best_ask = None

        if market_best_bid is not None and market_best_ask is not None:
            spread = market_best_ask - market_best_bid
            if spread > 0:
                spread = min(spread, 50)

                if spread > self.COST_DIFF_BUY * 3:
                    price_offset = round(spread / 3)
                else:
                    price_offset = self.COST_DIFF_BUY

                buy_price = market_best_bid + price_offset
                buy_price = max(self.START_COST, min(buy_price, market_best_ask - 1))

                sell_price = market_best_ask - price_offset
                sell_price = max(market_best_bid + 1, min(sell_price, self.MAX_COST))

                if len(buy_orders) < self.MAX_BUY_ORDERS:
                    if position < self.POSITION_LIMIT:
                        if avg_sell_price is None or buy_price < avg_sell_price:
                            available_buy = self.POSITION_LIMIT - position
                            if available_buy > 0:
                                buy_volume = min(available_buy, self.MAX_BUY_VOLUME)
                                order = OrderRequest(
                                    product=self.PRODUCT,
                                    price=buy_price,
                                    side=Side.BUY,
                                    volume=buy_volume
                                )
                                orders_to_send.append(order)
                        else:
                            if avg_sell_price is not None:
                                fallback_buy_price = int(avg_sell_price) - 1
                                if (fallback_buy_price >= self.START_COST and
                                    fallback_buy_price <= self.MAX_COST and
                                    fallback_buy_price < avg_sell_price and
                                    fallback_buy_price < market_best_ask if market_best_ask is not None else True):
                                    available_buy = self.POSITION_LIMIT - position
                                    if available_buy > 0:
                                        buy_volume = min(available_buy, self.MAX_BUY_VOLUME)
                                        order = OrderRequest(
                                            product=self.PRODUCT,
                                            price=float(fallback_buy_price),
                                            side=Side.BUY,
                                            volume=buy_volume
                                        )
                                        orders_to_send.append(order)
                                        print(f"Fallback buy: {fallback_buy_price} (avg_sell - 1) instead of {buy_price}")

                if len(sell_orders) < self.MAX_SELL_ORDERS:
                    if position > -self.POSITION_LIMIT:
                        if avg_buy_price is None or sell_price > avg_buy_price:
                            available_sell = self.POSITION_LIMIT + position
                            if available_sell > 0:
                                sell_volume = min(available_sell, self.MAX_SELL_VOLUME)
                                order = OrderRequest(
                                    product=self.PRODUCT,
                                    price=sell_price,
                                    side=Side.SELL,
                                    volume=sell_volume
                                )
                                orders_to_send.append(order)
                        else:
                            if avg_buy_price is not None:
                                fallback_sell_price = int(avg_buy_price) + 1
                                if (fallback_sell_price >= self.START_COST and
                                    fallback_sell_price <= self.MAX_COST and
                                    fallback_sell_price > avg_buy_price and
                                    fallback_sell_price > market_best_bid if market_best_bid is not None else True):
                                    available_sell = self.POSITION_LIMIT + position
                                    if available_sell > 0:
                                        sell_volume = min(available_sell, self.MAX_SELL_VOLUME)
                                        order = OrderRequest(
                                            product=self.PRODUCT,
                                            price=float(fallback_sell_price),
                                            side=Side.SELL,
                                            volume=sell_volume
                                        )
                                        orders_to_send.append(order)
                                        print(f"Fallback sell: {fallback_sell_price} (avg_buy + 1) instead of {sell_price}")
        elif market_best_bid is not None:
            if len(buy_orders) < self.MAX_BUY_ORDERS:
                buy_price = market_best_bid + self.COST_DIFF_BUY
                buy_price = max(self.START_COST, min(buy_price, self.MAX_COST))
                if position < self.POSITION_LIMIT:
                    if avg_sell_price is None or buy_price < avg_sell_price:
                        available_buy = self.POSITION_LIMIT - position
                        if available_buy > 0:
                            buy_volume = min(available_buy, self.MAX_BUY_VOLUME)
                            order = OrderRequest(
                                product=self.PRODUCT,
                                price=buy_price,
                                side=Side.BUY,
                                volume=buy_volume
                            )
                            orders_to_send.append(order)
                    else:
                        if avg_sell_price is not None:
                            fallback_buy_price = int(avg_sell_price) - 1
                            if (fallback_buy_price >= self.START_COST and
                                fallback_buy_price <= self.MAX_COST and
                                fallback_buy_price < avg_sell_price and
                                fallback_buy_price < market_best_ask if market_best_ask is not None else True):
                                available_buy = self.POSITION_LIMIT - position
                                if available_buy > 0:
                                    buy_volume = min(available_buy, self.MAX_BUY_VOLUME)
                                    order = OrderRequest(
                                        product=self.PRODUCT,
                                        price=float(fallback_buy_price),
                                        side=Side.BUY,
                                        volume=buy_volume
                                    )
                                    orders_to_send.append(order)
                                    print(f"Fallback buy: {fallback_buy_price} (avg_sell - 1) instead of {buy_price}")

        if orders_to_send:
            self._check_api_rate_limit()
            responses = self.send_mass_orders(orders_to_send)
            for i, response in enumerate(responses):
                if response:
                    order = orders_to_send[i]
                    print(f"Placed {order.side} {order.volume} @ {order.price}")

    def _handle_thin_spread(self, buy_orders: list, sell_orders: list, position: int, avg_buy_price: Optional[float],
                            avg_sell_price: Optional[float]) -> list:
        """Handle thin spread: buy/sell small lot and place order at better price"""
        if not self._last_orderbook:
            return []

        market_buy_orders = [o for o in self._last_orderbook.buy_orders if o.own_volume == 0]
        market_sell_orders = [o for o in self._last_orderbook.sell_orders if o.own_volume == 0]

        if not market_buy_orders or not market_sell_orders:
            return []

        best_bid_order = market_buy_orders[0]
        best_ask_order = market_sell_orders[0]

        orders_to_send = []
        current_position = position
        if best_bid_order.volume < self.MIN_VOLUME_THRESHOLD and len(market_buy_orders) > 1:
            next_bid_order = market_buy_orders[1]
            price_diff = best_bid_order.price - next_bid_order.price

            if price_diff >= self.PRICE_DIFF_THRESHOLD and len(buy_orders) < self.MAX_BUY_ORDERS:
                if current_position < self.POSITION_LIMIT:
                    buy_price_to_use = best_bid_order.price
                    if avg_sell_price is not None and best_bid_order.price >= avg_sell_price:
                        fallback_price = int(avg_sell_price) - 1
                        if (fallback_price >= self.START_COST and
                            fallback_price <= self.MAX_COST and
                            fallback_price < avg_sell_price and
                            fallback_price < self._best_ask if self._best_ask is not None else True):
                            buy_price_to_use = float(fallback_price)
                            print(f"Thin spread (bid): fallback buy {fallback_price} (avg_sell - 1)")

                    if avg_sell_price is None or buy_price_to_use < avg_sell_price:
                        buy_volume = min(best_bid_order.volume, self.MAX_BUY_VOLUME,
                                         self.POSITION_LIMIT - current_position)
                        if buy_volume > 0:
                            buy_order = OrderRequest(
                                product=self.PRODUCT,
                                price=buy_price_to_use,
                                side=Side.BUY,
                                volume=buy_volume
                            )
                            sell_price = (best_bid_order.price + next_bid_order.price) / 2
                            sell_price = max(self.START_COST, min(sell_price, self.MAX_COST))

                            if avg_buy_price is None or sell_price > avg_buy_price:
                                new_position = current_position + buy_volume
                                if abs(new_position) <= self.POSITION_LIMIT and len(sell_orders) < self.MAX_SELL_ORDERS:
                                    sell_volume = min(buy_volume, self.MAX_SELL_VOLUME,
                                                      self.POSITION_LIMIT + new_position)
                                    if sell_volume > 0:
                                        sell_order = OrderRequest(
                                            product=self.PRODUCT,
                                            price=sell_price,
                                            side=Side.SELL,
                                            volume=sell_volume
                                        )
                                        orders_to_send.extend([buy_order, sell_order])
                                        print(f"Thin spread (bid): buy {buy_volume} @ {best_bid_order.price}, sell {sell_volume} @ {sell_price}")
                                        current_position = new_position
                            else:
                                if avg_buy_price is not None:
                                    fallback_sell_price = int(avg_buy_price) + 1
                                    if (fallback_sell_price >= self.START_COST and
                                        fallback_sell_price <= self.MAX_COST and
                                        fallback_sell_price > avg_buy_price and
                                        fallback_sell_price > self._best_bid if self._best_bid is not None else True):
                                        new_position = current_position + buy_volume
                                        if abs(new_position) <= self.POSITION_LIMIT and len(
                                                sell_orders) < self.MAX_SELL_ORDERS:
                                            sell_volume = min(buy_volume, self.MAX_SELL_VOLUME,
                                                              self.POSITION_LIMIT + new_position)
                                            if sell_volume > 0:
                                                sell_order = OrderRequest(
                                                    product=self.PRODUCT,
                                                    price=float(fallback_sell_price),
                                                    side=Side.SELL,
                                                    volume=sell_volume
                                                )
                                                orders_to_send.extend([buy_order, sell_order])
                                                print(f"Thin spread (bid): fallback sell {sell_volume} @ {fallback_sell_price} (avg_buy + 1)")
                                                current_position = new_position
        if best_ask_order.volume < self.MIN_VOLUME_THRESHOLD and len(market_sell_orders) > 1:
            next_ask_order = market_sell_orders[1]
            price_diff = next_ask_order.price - best_ask_order.price

            if price_diff >= self.PRICE_DIFF_THRESHOLD and len(sell_orders) < self.MAX_SELL_ORDERS:
                if current_position > -self.POSITION_LIMIT:
                    sell_price_to_use = best_ask_order.price
                    if avg_buy_price is not None and best_ask_order.price <= avg_buy_price:
                        fallback_price = int(avg_buy_price) + 1
                        if (fallback_price >= self.START_COST and
                            fallback_price <= self.MAX_COST and
                            fallback_price > avg_buy_price and
                            fallback_price > self._best_bid if self._best_bid is not None else True):
                            sell_price_to_use = float(fallback_price)
                            print(f"Thin spread (ask): fallback sell {fallback_price} (avg_buy + 1)")

                    if avg_buy_price is None or sell_price_to_use > avg_buy_price:
                        sell_volume = min(best_ask_order.volume, self.MAX_SELL_VOLUME,
                                          self.POSITION_LIMIT + current_position)
                        if sell_volume > 0:
                            sell_order = OrderRequest(
                                product=self.PRODUCT,
                                price=sell_price_to_use,
                                side=Side.SELL,
                                volume=sell_volume
                            )
                            buy_price = (best_ask_order.price + next_ask_order.price) / 2
                            buy_price = max(self.START_COST, min(buy_price, self.MAX_COST))

                            if avg_sell_price is None or buy_price < avg_sell_price:
                                new_position = current_position - sell_volume
                                if abs(new_position) <= self.POSITION_LIMIT and len(buy_orders) < self.MAX_BUY_ORDERS:
                                    buy_volume = min(sell_volume, self.MAX_BUY_VOLUME,
                                                     self.POSITION_LIMIT - new_position)
                                    if buy_volume > 0:
                                        buy_order = OrderRequest(
                                            product=self.PRODUCT,
                                            price=buy_price,
                                            side=Side.BUY,
                                            volume=buy_volume
                                        )
                                        orders_to_send.extend([sell_order, buy_order])
                                        print(f"Thin spread (ask): sell {sell_volume} @ {best_ask_order.price}, buy {buy_volume} @ {buy_price}")
                            else:
                                if avg_sell_price is not None:
                                    fallback_buy_price = int(avg_sell_price) - 1
                                    if (fallback_buy_price >= self.START_COST and
                                        fallback_buy_price <= self.MAX_COST and
                                        fallback_buy_price < avg_sell_price and
                                        fallback_buy_price < self._best_ask if self._best_ask is not None else True):
                                        new_position = current_position - sell_volume
                                        if abs(new_position) <= self.POSITION_LIMIT and len(
                                                buy_orders) < self.MAX_BUY_ORDERS:
                                            buy_volume = min(sell_volume, self.MAX_BUY_VOLUME,
                                                             self.POSITION_LIMIT - new_position)
                                            if buy_volume > 0:
                                                buy_order = OrderRequest(
                                                    product=self.PRODUCT,
                                                    price=float(fallback_buy_price),
                                                    side=Side.BUY,
                                                    volume=buy_volume
                                                )
                                                orders_to_send.extend([sell_order, buy_order])
                                                print(f"Thin spread (ask): fallback buy {buy_volume} @ {fallback_buy_price} (avg_sell - 1)")

        return orders_to_send

    def _run_strategy(self) -> None:
        while self._strategy_running:
            try:
                self.execute_strategy()
            except Exception as e:
                print(f"Error in strategy execution: {e}")
            time.sleep(self._strategy_interval)

    def start_strategy(self, interval: float = 1.0) -> None:
        """Start strategy thread"""
        if self._strategy_thread and self._strategy_thread.is_alive():
            print("Strategy thread already running")
            return

        self._strategy_interval = interval
        self._strategy_running = True
        self._strategy_thread = Thread(target=self._run_strategy, daemon=True)
        self._strategy_thread.start()
        print(f"Strategy thread started (interval: {interval}s)")

    def stop_strategy(self) -> None:
        self._strategy_running = False
        if self._strategy_thread:
            self._strategy_thread.join(timeout=10.0)
        print("Strategy thread stopped")


if __name__ == "__main__":
    CMI_URL = "http://ec2-18-203-201-148.eu-west-1.compute.amazonaws.com/"
    USERNAME = "Cora Amsterdam"
    PASSWORD = "123egor435"

    bot = TradingBot(CMI_URL, USERNAME, PASSWORD)

    try:
        print("Starting bot...")
        bot.start(on_orderbook=None)
        print("SSE connection established for trades. Orderbook polled via API every 10 seconds.")

        import time

        time.sleep(2)

        bot.start_strategy(interval=1.0)
        print("Bot started. Press Ctrl+C to stop.")
        print("Statistics printed every 10 seconds.\n")

        last_stats_time = time.time()
        stats_interval = 10

        while True:
            time.sleep(10)

            current_time = time.time()
            if current_time - last_stats_time >= stats_interval:
                bot.print_statistics()
                last_stats_time = current_time

    except KeyboardInterrupt:
        print("\nStopping bot...")
        bot.stop_strategy()
        bot.print_statistics()
        bot.stop()
        print("Bot stopped.")