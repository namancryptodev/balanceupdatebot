import time;
import math;
import traceback;
from copy import deepcopy;
from threading import Lock;
from decimal import Decimal;
from collections import defaultdict;
# from .utils import worker;

class Strategy:
	_zero = Decimal();
	_inf = Decimal(math.inf);
	
	def __init__(self, live=False, *args, **kwargs):
		self._live = live;
		self.next_trade = defaultdict(lambda: defaultdict(int));
		self.next_trade_locks = defaultdict(lambda: defaultdict(Lock));
		
		self.last_trade = defaultdict(lambda: defaultdict(int));
		self.trades = defaultdict(int);
	
	def __str__(self):
		return f"Arbitrage Strategy ({'live' if self._live else 'dev'} mode)";
	
	def work(self, core, data):
		orderbooks = data["orderbooks"];
		wallets = data["wallets"];
		settings = data["settings"];
		symbol = data["symbol"];
		# core = data["core"];
		
		exchanges = list(orderbooks.keys());
		token,quote = symbol.split("-");
		order_info = None;
		
		# BUY on exchange 0
		if self._live:
			try: quote_amount = wallets[exchanges[0]][quote];
			except: quote_amount = None;
			
			try: token_amount = wallets[exchanges[1]][token];
			except: token_amount = None;
		else:
			quote_amount = Strategy._inf;
			token_amount = Strategy._inf;
		
		if quote_amount is not None and token_amount is not None and quote_amount > Strategy._zero and token_amount > Strategy._zero:
			asks = orderbooks[exchanges[0]]["asks"];
			bids = orderbooks[exchanges[1]]["bids"];
			
			settings["quote_available"] = quote_amount;
			settings["tokens_available"] = token_amount;
			
			try:
				core.debug(f"Calculating arbitrage of {symbol} between {exchanges[0]} and {exchanges[1]}");
				order_info = core.calculateArbitrage(asks, bids, **settings);
			except Exception as e:
				core.error(f"Error while calculating BUY arbitrage; {str(e)}");
				core.error(traceback.format_exc());
				order_info = None;
			
			if order_info is not None:
				order_info["buy"] = exchanges[0];
				order_info["sell"] = exchanges[1];
				return order_info;
		
		# BUY on exchange 1
		if self._live:
			try: quote_amount = wallets[exchanges[1]][quote];
			except: quote_amount = None;
			
			try: token_amount = wallets[exchanges[0]][token];
			except: token_amount = None;
		else:
			quote_amount = Strategy._inf;
			token_amount = Strategy._inf;
			
		if quote_amount is not None and token_amount is not None and quote_amount > Strategy._zero and token_amount > Strategy._zero:
			asks = orderbooks[exchanges[1]]["asks"];
			bids = orderbooks[exchanges[0]]["bids"];
			
			settings["quote_available"] = quote_amount;
			settings["tokens_available"] = token_amount;
			
			try:
				core.debug(f"Calculating arbitrage of {symbol} between {exchanges[1]} and {exchanges[0]}");
				order_info = core.calculateArbitrage(asks, bids, **settings);
			except Exception as e:
				core.error(f"Error while calculating SELL arbitrage; {str(e)}");
				core.error(traceback.format_exc());
				order_info = None;
			
			if order_info is not None:
				order_info["buy"] = exchanges[1];
				order_info["sell"] = exchanges[0];
		
		return order_info;
	
	def call(self, core, symbol, exchange, targets, timestamp=None):
		try:
			if timestamp is None:
				timestamp = time.time()*1000;
			
			with self.next_trade_locks[exchange][symbol]:
				if timestamp < self.next_trade[exchange][symbol]:
					return False;
			
			settings = deepcopy(core._settings.get(symbol, {}));
			
			with core.orderbook_locks[exchange][symbol]:
				exchange_ob = deepcopy(core.orderbook[exchange][symbol]); # make copy so we don't have to use lock every time in loop
			
			res = [];
			for target in targets:
				with core.orderbook_locks[target][symbol]:
					target_ob = deepcopy(core.orderbook[target][symbol]);
				
				data = {
					"orderbooks":{
						exchange:deepcopy(exchange_ob),
						target:target_ob
					},
					"wallets":{
						exchange:core.wallet[exchange],
						target:core.wallet[target]
					},
					"settings":settings,
					"symbol":symbol
				};
				
				res.append(self.work(core, data));
			
			res = [x for x in res if x is not None];
			if len(res) == 0:
				return False;
			
			possible_trades_sorted = sorted(res, key = lambda x: x["profit"], reverse=True);
			order_info = possible_trades_sorted[0];
			
			buy_exchange = order_info["buy"];
			sell_exchange = order_info["sell"];
			
			with self.next_trade_locks[buy_exchange][symbol] and self.next_trade_locks[sell_exchange][symbol]:
				if timestamp < self.next_trade[buy_exchange][symbol] or timestamp < self.next_trade[sell_exchange][symbol]:
					return False;
				
				self.next_trade[buy_exchange][symbol] = time.time()*1000+4000;
				self.next_trade[sell_exchange][symbol] = time.time()*1000+4000;
			
			# a = time.time() - self.last_trade[buy_exchange][symbol] > 25;
			# b = time.time() - self.last_trade[sell_exchange][symbol] > 25;
			
			# if a and b:
				# self.trades[symbol] += 1;
				# core.info(f"[TRADES] {self.trades}");
				
			core.info(f"All possible trades for {symbol}: {possible_trades_sorted}");
			core.info(f"Best trade for {symbol}: [{buy_exchange}:{sell_exchange}] {order_info}");
			
			order_info_str = f"Amount: {order_info['amount']}\r\nBuy price: {order_info['buy_price']}\r\nSell price: {order_info['sell_price']}\r\nBuy cost: {order_info['buy_cost']}\r\nSell cost: {order_info['sell_cost']}\r\nProfit: {order_info['profit']}";
			core._pushover.push("Live trade 1", f"[{symbol}] {buy_exchange} & {sell_exchange}\r\n{order_info_str}");
			
			self.last_trade[buy_exchange][symbol] = time.time();
			self.last_trade[sell_exchange][symbol] = time.time();
			
			if not self._live:
				return False;
			
			try:
				msg = {
					"type":"exchange",
					"action":"order"
				};
				
				msg["data"] = {
					"type":"ioc",
					"side":"buy",
					"symbol":symbol,
					"amount":str(order_info["amount"]),
					"price":str(order_info["buy_price"])
				};
				
				try:
					res = core.send(buy_exchange, msg);
				except Exception as e:
					core.error(str(e));
					core.error(traceback.format_exc());
					res = {"result":-1, "error":str(e)};
				
				core.info(f"[BUY ORDER RESULT] {res}");
				
				if res["result"] == -1:
					core.info(f"buy order failed, reason: {res.get('error', 'unknown error')}");
					core._pushover.push("Trade Failed", "Nothing was purchased");
					return False;
				
				try:
					amount_purchased = Decimal(res["data"]["amount"]);
				except Exception as e:
					core._pushover.push("Unexpected Error", f"Order succeeded, but we failed to retrieve amount purchased; {str(e)}", priority=1);
					core.error(str(e));
					core.error(traceback.format_exc());
					return False;
				
				if amount_purchased == Strategy._zero:
					core.info(f"We purchased nothing, skipping trade...");
					core._pushover.push("Trade Failed", "Seems like we failed to purchase any coins, skipping...");
					return False;
				
				msg["data"].update({
					"side":"sell",
					"amount":str(amount_purchased)
					# "price":str(order_info["sell_price"])
				});
				
				price_old = msg["data"]["price"];
				if sell_exchange == "bitget": # bitget has 5% price difference limit for trades
					try: price_new = core.orderbook[sell_exchange][symbol]["bids"][0][0]*Decimal("0.96");
					except: price_new = core.orderbook[sell_exchange][symbol]["asks"][0][0]*Decimal("0.96");
					
					core.info(f"changing BitGet sell price from {price_old} to {price_new}");
					msg["data"]["price"] = str(price_new);
				
				try:
					res = core.send(sell_exchange, msg);
				except Exception as e:
					core.error(str(e));
					core.error(traceback.format_exc());
					res = {"result":-1, "error":str(e)};
				
				core.info(f"[SELL ORDER RESULT] {res}");
				
				try: amount_sold = Decimal(res["data"]["amount"]);
				except: amount_sold = Strategy._zero;
				
				if res["result"] == -1:
					err = res.get("error", "unknown error");
					core.info(f"sell order failed, reason: {err}");
					core._pushover.push("Failed Trade", f"Failed to sell purchased tokens with error; {err}", priority=1);
				
				remaining = amount_purchased - amount_sold;
				if remaining / amount_purchased >= Decimal("0.05"):
					msg["data"]["type"] = "limit";
					msg["data"]["amount"] = str(remaining);
					msg["data"]["price"] = str(price_old);
					
					core._pushover.push("Selling Remaining Tokens", f"Opening a sell limit order for {symbol} on {buy_exchange} to sell remaining {remaining} tokens on buy price");
					
					try:
						res = core.send(buy_exchange, msg);
					except Exception as e:
						core.error(str(e));
						core.error(traceback.format_exc());
						res = {"result":-1, "error":str(e)};
				
				f = core.info;
				priority = 0;
				if amount_sold > Strategy._zero:
					title = "Successful Trade";
					msg = f"Successfully traded {amount_sold} of {symbol} on {buy_exchange} and {sell_exchange}. Estimated profit: {round(order_info['profit'] * amount_sold / order_info['amount'], 8)}";
				else:
					f = core.warning;
					priority = 1;
					title = "Failed Trade";
					msg = f"Failed to sell any coins on {sell_exchange}, opened limit sell order on {buy_exchange} to sell all coins at buy price";
				
				f(msg);
				core._pushover.push(title, msg, priority=priority);
				
			except Exception as e:
				core.error(f"Unexpected error; {str(e)}");
				core.error(traceback.format_exc());
				core._pushover.push(f"Unexpected Error", f"Unexpected error while attempting to trade; {str(e)}", priority=1);
			
		except Exception as e:
			core.error(f"Unexpected error; {str(e)}");
			core.error(traceback.format_exc());
		