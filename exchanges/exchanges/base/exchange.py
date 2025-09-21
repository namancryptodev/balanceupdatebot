import decimal;
import inspect;
import time;
import traceback;
import logging;
import math;

from copy import copy, deepcopy;
from decimal import Decimal;
from threading import Thread, Lock;
from sortedcontainers import SortedDict;
from collections import defaultdict;

from .mapped import Mapped;
from .exceptions import UnauthorizedError;

class Exchange(Mapped):
	def __init__(self, exchange_name, url, key=None, secret=None, url_auth=None, direct_deposit=False, update_delay=True, depth_limit=None, logger=None):
		Mapped.__init__(self);
		
		# decimal.getcontext().prec = 84;
		decimal.getcontext().rounding = decimal.ROUND_DOWN;
		
		self.log_update_delay = 3600;
		self._traded = False;
		self._logger = logging.getLogger(logger);
		self.exchange_name = exchange_name
		self.direct_deposit = direct_deposit;
		
		self.url = url;
		self.url_auth = url_auth;
		
		self.key = key if key is not None else "";
		self.secret = secret if secret is not None else "";
		
		self.wallets = {};
		self.currencies = {};
		self.symbols = {};
		
		self.last_update = defaultdict(int);
		self.last_ob_update = {};
		self.last_ticker_update = {};
		
		self.order_book = defaultdict(lambda: {"asks": SortedDict(), "bids": SortedDict(), "updated":False, "ts":0});
		self.order_book_locks = defaultdict(Lock);
		
		self.order_book_buffer = defaultdict(lambda: {"asks": SortedDict(), "bids": SortedDict()});
		self.order_book_buffer_locks = defaultdict(Lock);
		
		self.orderbookCallback = None;
		self.depth_limit = depth_limit or 100;
		
		self.trade_queue_thread = None;
		self.trade_queue = {};
		self.update_queue = [];
		self.update_queue_running = False;
		
		self.orderbookCallback = None;
		self.balanceCallback = None;
		self.saveWalletBalanceCallback = None;
		self.update_delay = update_delay;
		
		# mappings for quote pairs
		self.ticker = {};
		self.tickers = [];
		
		self.subscribed = [];
		self.running = True;
		
		# PUBLIC WS
		self.ws = None;
		self.ws_thread = None;
		self.ws_close_callback = None;
		
		# PRIVATE WS
		self.ws_account = None;
		self.ws_account_thread = None;
		self.ws_account_close_callback = None;
		
		# PERIODIC UPDATES [IN CASE OF NO PRIVATE WS]
		self.wallet_update_thread = None;
		
		# ORDERBOOK SYNC
		self.order_book_sync_thread = None;
		self.order_book_call_thread = None;

	def _floor(self, amount, precision):
		sign = int(math.copysign(1, amount));
		amount = abs(Decimal(str(amount)));
		
		if precision == 0 or precision == 1: # 0 decimal numbers, 1 decimal number or "1.0 units" has to always floor whole number to 0 decimals, or we'd have to separate between "0.0001" and "4" for every exchange
			return Decimal(str(math.floor(amount))) * sign;
		
		if precision < 1:
			amount_expanded = Decimal(math.floor(amount / precision));
			return (amount_expanded * precision) * sign;
		
		precision = max(1, int(precision));
		amount_expanded = Decimal(math.floor(amount * 10**precision));
		return Decimal(str(amount_expanded / (10**precision))) * sign;
	
	## logging
	def info(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.info(msg);
		
	def error(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.error(msg);
	
	def warning(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.warning(msg);
	
	def debug(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.debug(msg);
	
	def _startOrderBookThreads(self):
		self.order_book_sync_thread = Thread(target=self._orderBookSync);
		self.order_book_sync_thread.start();
		
		self.order_book_call_thread = Thread(target=self._orderbookCall);
		self.order_book_call_thread.start();
	
	def threadFun(self, ws):
		while self.running:
			try: ws.run_forever();
			except: time.sleep(5);
	
	def _walletUpdateFun(self, delay=30):
		lastUpdate = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time() - lastUpdate < delay and not self._traded:
				continue;
			
			try:
				self.updateWallet();
				self._traded = False;
			except Exception as e:
				self.error(f"failed to update wallets, will try again in 5 seconds; {str(e)}");
				# self.error(traceback.format_exc());
				
				lastUpdate = time.time()-delay+5; # try to update in 5 seconds again
				continue;
			
			lastUpdate = time.time();
	
	def _tradeQueueFun(self):
		while len(self.trade_queue) > 0:
			time.sleep(3);
			
			self.updateWallet();
			
			to_delete = [];
			for pair,trade_info in self.trade_queue.items():
				try: token,quote = pair.split("-");
				except: continue;
				
				if token not in self.wallets: continue;
				if self.wallets[token] < trade_info[1]: continue;
				
				local_pair = self.getLocalSymbol(pair);
				if local_pair is None:
					self.info(f"\t[ERROR] failed to find a local pair name for {pair}");
					continue;
				
				try:
					self.sell(pair, trade_info[0], trade_info[1], "limit");
					to_delete.append(pair);
				except Exception as e:
					self.info(f"\t[ERROR] failed to add a limit trade to sell {trade_info[1]} of {pair} @ {trade_info[0]}; reason: {str(e)}");
			
			for pair in to_delete:
				if pair not in self.trade_queue: continue;
				del self.trade_queue[pair];
			
			if len(to_delete) > 0:
				self.updateWallet();
		
		self.trade_queue_thread = None;
	
	def print(self, *args):
		self.info(*args);
		
		if len(args) > 0:
			args = list(args);
			if type(args[0]) == str:
				args[0] = args[0].replace("\t", "");
			args = tuple(args);
			
		print(f"[{type(self).__name__}]", *args);
	
	## API calls & signing
	def get(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def post(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def call(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def getSymbols(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def getWallets(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def getDepositAddress(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def generateDepositAddress(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def withdraw(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def buy(self, symbol, price, amount, type="fok"):
		self.info(f"buy({symbol}, {price}, {amount}, {type}) call");
		return self.order(symbol, price, abs(amount), type);
	
	def sell(self, symbol, price, amount, type="fok"):
		self.info(f"sell({symbol}, {price}, {amount}, {type}) call");
		return self.order(symbol, price, -abs(amount), type);
	
	def order(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	
	## WEBSOCKET FUNCTIONS
	def subscribe(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def unsubscribe(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def unsubscribe_from_token(self, _symbol):
		self.info(f"unsubscribe_from_token({_symbol}) call");
		_symbol = _symbol.upper();
		
		to_unsubscribe = [];
		for pair,channel in self.subscribed:
			if channel != "orderbook": continue;
			if _symbol in pair:
				to_unsubscribe.append(pair);
		
		self.info(f"\tshould unsubscribe from {to_unsubscribe}");
		for pair in to_unsubscribe:
			try:
				self.unsubscribe(pair);
			except ValueError as ve:
				self.info(f"\t[ERROR] failed to unsubscribe from {pair}: {str(ve)}");
			except Exception as e:
				self.info(f"\t[ERROR] failed to unsubscribe from {pair}: unknown error");
				self.info(traceback.format_exc());
	
	def isSubscribed(self, _symbol, _type="orderbook"):
		return [_symbol, _type] in self.subscribed;
	
	def close(self):
		self.info("closing");
		self.running = False;
		
		if self.ws is not None: self.ws.close();
		if self.ws_account is not None: self.ws_account.close();
		if self.ws_thread is not None: self.ws_thread.join();
		if self.ws_account_thread is not None: self.ws_account_thread.join();
		if self.wallet_update_thread is not None: self.wallet_update_thread.join();
		if self.order_book_sync_thread is not None: self.order_book_sync_thread.join();
		if self.order_book_call_thread is not None: self.order_book_call_thread.join();
		
		self.info("closed");
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		self.info("WS opened");
		
		subscriptions = deepcopy(self.subscribed); # TODO: we don't need deepcopy, since we reinitialize self.subscribed
		self.subscribed = [];
		
		for subscription in subscriptions:
			try:
				self.subscribe(subscription[0], type=subscription[1]);
			except Exception as e:
				self.info(f"\tfailed to subscribe to {subscription}; {str(e)}");
			
			time.sleep(1);
	
	def onOpenAccount(self):
		self.info("WS Account opened");
		
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified, can't authorize account websocket");
	
	def onClose(self):
		# with self.order_book_lock and self.order_book_buffer_lock:
		self.order_book = defaultdict(lambda: {"asks": SortedDict(), "bids": SortedDict(), "updated":False, "ts":0});
		self.order_book_buffer = defaultdict(lambda: {"asks": SortedDict(), "bids": SortedDict()});
		
		self.ticker = {};
		self.removeAllChannelMappings();
		self.info("WS closed");
		
		if self.ws_close_callback is not None:
			self.ws_close_callback();
	
	def onCloseAccount(self):
		self.info("WS Account closed");
		
		if self.ws_account_close_callback is not None:
			self.ws_account_close_callback();
		
	def onError(self, error):
		self.error(f"[WS] {error}");
		if self.ws is not None and not self.ws.sock.connected:
			self.error(f"[WS] not connected");
	
	def onErrorAccount(self, error):
		self.error(f"[WS ACCOUNT] {error}");
		if self.ws_account is not None and not self.ws_account.sock.connected:
			self.error(f"[WS ACCOUNT] not connected");
	
	def onMessage(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	def onMessageAccount(self):
		raise NotImplementedError(f"Function '{inspect.currentframe().f_code.co_name}' is not implemented for {type(self).__name__}");
	
	
	## UTIL FUNCTIONS
	def setOrderbookCallback(self, cb):
		if cb is None:
			self.orderbookCallback = None;
			return;
		
		def _cb(symbol, timestamp=None):
			if self.update_delay and time.time()*1000-self.last_update[symbol] < 500:
				return False;
			
			# self.last_update[symbol] = timestamp or time.time()*1000;
			self.last_update[symbol] = time.time()*1000;
			cb(self.getGeneralSymbol(symbol), timestamp);
			return True;
		
		self.orderbookCallback = _cb;
	
	def setBalanceCallback(self, cb):
		self.balanceCallback = cb;
	def setSaveWalletBalanceCallback(self, cb):
		self.saveWalletBalanceCallback = cb;
  
	def getOrderBook(self, symbol, convert=None):
		symbol = self.getLocalSymbol(symbol);
		if symbol is None or symbol not in self.order_book:
			return {"asks":[], "bids":[]};
		
		with self.order_book_locks[symbol]:
			if convert is None:
				return {
					"asks":[[k,v] for k,v in self.order_book[symbol]["asks"].items()[:100]], # TODO: do we need to limit this to 100?
					"bids":[[k,v] for k,v in self.order_book[symbol]["bids"].items()[:-101:-1]]
				};
			else:
				return {
					"asks":[[convert(k),convert(v)] for k,v in self.order_book[symbol]["asks"].items()[:100]], # TODO: do we need to limit this to 100?
					"bids":[[convert(k),convert(v)] for k,v in self.order_book[symbol]["bids"].items()[:-101:-1]]
				};
		
	def getTicker(self, _symbol):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None or symbol not in self.ticker:
			return None;
		
		return self.ticker[symbol];
	
	def updateWallet(self):
		self.info("updateWallet() call");
		
		new_wallets = self.getWallets();
		if new_wallets == self.wallets:
			return;
		
		self.wallets = new_wallets;
		self.info(f"{self.exchange_name} Wallet updated: {self.wallets}");
		
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)

	def queueTrade(self, _symbol, native_price, token_amount):
		self.info(f"queueTrade({_symbol}, {native_price}, {token_amount}) call");
		
		if _symbol in self.trade_queue:
			self.info(f"\t[ERROR] another trade for '{_symbol}' is already queued");
			return False;
		
		if self.getLocalSymbol(_symbol) is None:
			self.info(f"\t[ERROR] failed to find local symbol for '{_symbol}'");
			return False;
		
		token,quote = _symbol.split("-");
		symbol = self.getLocalSymbol(token);
		if symbol is None: symbol = token;
		
		if symbol in self.wallets and self.wallets[symbol] >= Decimal(str(token_amount)):
			self.info(f"\twe have {self.wallets[symbol]} of {symbol} in wallet, only {token_amount} is required for queue trade; trading before deposit");
			try:
				self.sell(_symbol, native_price, token_amount, "limit");
				return;
			except Exception as e:
				self.info(f"\t[ERROR] failed to add a limit trade to sell {token_amount} of {pair} @ {native_price}; reason: {str(e)}");
		
		self.trade_queue[_symbol] = [native_price, token_amount];
		self.info(f"\tsuccessfully queued trade {[native_price, token_amount]} for '{_symbol}'");
		
		return True;
	
	def getWalletAmount(self, _symbol):
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try: return self.wallets[symbol];
		except: return Decimal();
	
	def getGeneralWallet(self):
		return {(self.getGeneralSymbol(k) or k):v for k,v in self.wallets.items()}
	
	
	## ORDERBOOK SYNC
	def setOrderBook(self, _symbol, asks, bids, update_time=None, custom_data=None):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise Exception(f"Could not find local symbol for {_symbol}");
		
		if not asks:
			asks = [];
		
		if not bids:
			bids = [];
		
		asks_sorted = SortedDict(asks);
		bids_sorted = SortedDict(bids);
		
		if self.depth_limit is not None:
			if len(asks_sorted) > self.depth_limit:
				asks_sorted = self._truncateOrderBook(asks_sorted, self.depth_limit);
			if len(bids_sorted) > self.depth_limit:
				bids_sorted = self._truncateOrderBook(bids_sorted, -self.depth_limit);
		
		with self.order_book_locks[symbol]:
			asks_ob = self.order_book[symbol]["asks"];
			bids_ob = self.order_book[symbol]["bids"];
			
			if asks_ob != asks_sorted or bids_ob != bids_sorted:
				self.order_book[symbol] = {"asks":asks_sorted, "bids":bids_sorted, "updated":True, "ts":update_time or time.time()*1000};
			
			if isinstance(custom_data, dict):
				for k, v in custom_data.items():
					self.order_book[symbol][k] = v;
	
	def removeOrderBook(self, _symbol):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise Exception(f"Could not find local symbol for {_symbol}");
		
		with self.order_book_locks[symbol]:
			self.order_book.pop(symbol, None);
		
		with self.order_book_buffer_locks[symbol]:
			self.order_book_buffer.pop(symbol, None);
	
	def updateOrderBook(self, _symbol, asks, bids, update_time=None):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise Exception(f"Could not find local symbol for {_symbol}");
		
		if symbol not in self.order_book:
			return;
		
		with self.order_book_buffer_locks[symbol]:
			self.order_book_buffer[symbol]["asks"].update(asks);
			self.order_book_buffer[symbol]["bids"].update(bids);
			self.order_book_buffer[symbol]["ts"] = update_time or time.time()*1000;
	
	def _orderBookSync(self):
		while self.running:
			time.sleep(0.1);
			
			for symbol,updates in copy(self.order_book_buffer).items():
				with self.order_book_buffer_locks[symbol]:
					self.order_book_buffer.pop(symbol, None);
					
				if symbol not in self.order_book:
					continue;
			
				if not updates["asks"] and not updates["bids"]:
					continue;
				
				with self.order_book_locks[symbol]:
					if updates["asks"]:
						self._syncOrderBook(self.order_book[symbol]["asks"], updates["asks"])
					
					if updates["bids"]:
						self._syncOrderBook(self.order_book[symbol]["bids"], updates["bids"])
				
					if self.depth_limit is not None:
						if len(self.order_book[symbol]["asks"]) > self.depth_limit:
							self.order_book[symbol]["asks"] = self._truncateOrderBook(self.order_book[symbol]["asks"], self.depth_limit);
						if len(self.order_book[symbol]["bids"]) > self.depth_limit:
							self.order_book[symbol]["bids"] = self._truncateOrderBook(self.order_book[symbol]["bids"], -self.depth_limit);
					
					self.order_book[symbol]["ts"] = updates.get("ts", time.time()*1000);
					self.order_book[symbol]["updated"] = True;
	
	def _syncOrderBook(self, ob, updates):
		for price, amount in updates.items():
			if amount != 0:
				ob[price] = amount;
			else:
				ob.pop(price, None);
	
	def _truncateOrderBook(self, ob, limit):
		return SortedDict(ob.items()[:limit]) if limit >= 0 else SortedDict(ob.items()[limit:]);
	
	def _orderbookCall(self):
		while self.running:
			time.sleep(0.05);
			
			if self.orderbookCallback is None:
				continue;
			
			for symbol,data in copy(self.order_book).items():
				if "updated" not in data or not data["updated"]:
					continue;
				
				data["updated"] = not self.orderbookCallback(symbol, data["ts"]);
