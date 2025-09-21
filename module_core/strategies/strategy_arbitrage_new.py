import time;
import math;
import traceback;
from copy import deepcopy;
from threading import Lock;
from decimal import Decimal;
# from .utils import worker;
from dataclasses import dataclass
from collections import defaultdict;

_ZERO = Decimal();
_INF = Decimal(math.inf);

@dataclass
class ArbiSettings:
	core: object;
	symbol: str;
	token: str;
	quote: str;
	orderbooks: dict;
	wallets: dict;
	exchanges: list;
	settings: dict;
	live: bool;
	
	result: dict;
	
	def calc(self):
		self.result = None;
		
		if len(self.exchanges) != 2:
			raise ValueError("'exchanges' is not size of 2");
	
		if self.live:
			try: quote_amount = self.wallets[self.exchanges[0]][self.quote];
			except: quote_amount = None;
			
			try: token_amount = self.wallets[self.exchanges[1]][self.token];
			except: token_amount = None;
		else:
			quote_amount = _INF;
			token_amount = _INF;
		
		# print(quote_amount)
		# print(token_amount);
		if quote_amount is None or token_amount is None or quote_amount <= _ZERO or token_amount <= _ZERO:
			return;
		
		self.settings["quote_available"] = quote_amount;
		self.settings["tokens_available"] = token_amount;
		
		asks = self.orderbooks[self.exchanges[0]]["asks"];
		bids = self.orderbooks[self.exchanges[1]]["bids"];
		
		try:
			self.core.debug(f"Calculating arbitrage of {self.symbol} between {self.exchanges[0]} and {self.exchanges[1]}");
			self.result = self.core.calculateArbitrage(asks, bids, **self.settings);
		except Exception as e:
			self.core.error(f"Error while calculating BUY arbitrage; {str(e)}");
			self.core.error(traceback.format_exc());
			self.result = None;
		
		if self.result is not None:
			self.result["buy"] = self.exchanges[0];
			self.result["sell"] = self.exchanges[1];


class Strategy:
	def __init__(self, live=False, *args, **kwargs):
		self._live = live;
		self.last_trade = defaultdict(lambda: defaultdict(int));
		self.last_trade_locks = defaultdict(lambda: defaultdict(Lock));
	
	def __str__(self):
		return f"Arbitrage Strategy New ({'live' if self._live else 'dev'} mode)";
	
	def _checkArbitrage(self, settings):
		# BUY on exchange 0
		settings.calc();
		if settings.result is not None:
			return settings;
		
		# BUY on exchange 1
		settings.exchanges = settings.exchanges[::-1];
		settings.calc();
		return settings;
	
	def call(self, core, symbol, exchange, targets, timestamp=None, _start=None):
		res = self._call(core, symbol, exchange, targets, timestamp);
		
		if _start is not None:
			core.times.append(time.time()-_start);
		
		return res;
	
	def _call(self, core, symbol, exchange, targets, timestamp=None):
		try:
			if timestamp is None:
				timestamp = time.time()*1000;
			
			## check targets for arbitrage
			settings = core.getSettings(symbol);
			
			with core.orderbook_locks[exchange][symbol]:
				exchange_ob = core.getOrderBook(exchange, symbol); # make copy so we don't have to use lock every time in loop
			
			res = [];
			for target in targets:
				with core.orderbook_locks[target][symbol]:
					target_ob = core.getOrderBook(target, symbol);
				
				token,quote = symbol.split("-");
				
				arbiSettings = ArbiSettings(**{
					"live": self._live,
					"core": core,
					"symbol": symbol,
					"token": token,
					"quote": quote,
					"settings": settings,
					"orderbooks": {
						exchange: exchange_ob,
						target: target_ob
					},
					"wallets": {
						exchange: core.wallet[exchange],
						target: core.wallet[target]
					},
					"exchanges": [exchange, target],
					"result":None
				});
				
				res.append(self._checkArbitrage(arbiSettings));
			
			res = [x.result for x in res if x.result is not None];
			if not res:
				return False;
			
			possible_trades_sorted = sorted(res, key = lambda x: x["profit"], reverse=True);
			order_info = possible_trades_sorted[0];
			
			buy_exchange = order_info["buy"];
			sell_exchange = order_info["sell"];
			
			with self.last_trade_locks[buy_exchange][symbol] and self.last_trade_locks[sell_exchange][symbol]:
				if timestamp < self.last_trade[buy_exchange][symbol] or timestamp < self.last_trade[sell_exchange][symbol]:
					return False;
				
				self.last_trade[buy_exchange][symbol] = time.time()*1000+4000;
				self.last_trade[sell_exchange][symbol] = time.time()*1000+4000;
			
			core.info(f"All possible trades for {symbol}: {possible_trades_sorted}");
			core.info(f"Best trade for {symbol}: [{buy_exchange}:{sell_exchange}] {order_info}");
			core._pushover.push("Live trade 1", f"[{symbol}] {buy_exchange} & {sell_exchange}\r\n{str(order_info)}");
			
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
				
				if amount_purchased == _ZERO:
					core.info(f"We purchased nothing, skipping trade...");
					core._pushover.push("Trade Failed", "Seems like we failed to purchase any coins, skipping...");
					return False;
				
				msg["data"].update({
					"side":"sell",
					"amount":str(amount_purchased)
					# "type":"limit"
				});
				
				# sell_price = order_info["sell_price"]/order_info["buy_price"]-Decimal("1.005");
				# sell_price /= 2;
				# sell_price += Decimal("1.005");
				# sell_price *= order_info["buy_price"];
				# msg["data"]["price"] = str(sell_price);
				
				# if buy_exchange == "binance":
					# time.sleep(0.5) # give binance a little time to update balance internally, for some reason takes time
					
				try:
					res = core.send(sell_exchange, msg);
				except Exception as e:
					core.error(str(e));
					core.error(traceback.format_exc());
					res = {"result":-1, "error":str(e)};
				
				core.info(f"[SELL ORDER RESULT] {res}");
				
				try: amount_sold = Decimal(res["data"]["amount"]);
				except: amount_sold = _ZERO;
				
				if res["result"] == -1:
					err = res.get("error", "unknown error");
					core.info(f"sell order failed, reason: {err}");
					core._pushover.push("Failed Trade", f"Failed to sell purchased tokens with error; {err}", priority=1);
				
				remaining = amount_purchased - amount_sold;
				if remaining / amount_purchased >= Decimal("0.05"):
					msg["data"]["type"] = "limit";
					msg["data"]["amount"] = str(remaining);
					
					core._pushover.push("Selling Remaining Tokens", f"Opening a sell limit order for {symbol} on {buy_exchange} to sell remaining {remaining} tokens on buy price");
					
					try:
						res = core.send(buy_exchange, msg);
					except Exception as e:
						core.error(str(e));
						core.error(traceback.format_exc());
						res = {"result":-1, "error":str(e)};
				
				f = core.info;
				priority = 0;
				if amount_sold > _ZERO:
					title = "Successful Trade";
					msg = f"Successfully traded {amount_sold} of {symbol} on {buy_exchange} and {sell_exchange}. Estimated profit: {round(order_info['profit'] * amount_sold / order_info['amount'], 8)}";
				else:
					f = core.warning;
					priority = 1;
					title = "Failed Trade";
					msg = f"Failed to sell any coins on {sell_exchange}, opened limit sell order on {buy_exchange} to sell all coins at buy price";
				
				f(msg);
				core._pushover.push(title, msg, priority=priority);
				
				# bp = order_info["buy_price"];
				# _msg = f"""[{symbol}] {buy_exchange.capitalize()}
# Amount: {amount_purchased}
# Buy Price: ${bp}
# Sell price: ${sell_price}
# Profit inc. fees: ${(sell_price-bp)*amount_purchased}""";

				# self._pushover.push("Trade", _msg, priority=1);
				
			except Exception as e:
				core.error(f"Unexpected error; {str(e)}");
				core.error(traceback.format_exc());
				core._pushover.push(f"Unexpected Error", f"Unexpected error while attempting to trade; {str(e)}", priority=1);
			
		except Exception as e:
			core.error(f"Unexpected error; {str(e)}");
			core.error(traceback.format_exc());
		