import time, json, traceback;
import requests, websocket;
import hashlib, hmac, gzip;
import urllib.parse;

from threading import Thread, Lock;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bitrue(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="bitrue",
			url = "https://www.bitrue.com/api/v1/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.deposit_addresses = {};
		self.deposit_addresses_lock = Lock();
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws.bitrue.com/kline-api/ws", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.wallet_update_thread is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.updateWallet();
		self.wallet_update_thread = Thread(target=self._walletUpdateFun);
		self.wallet_update_thread.start();
	
	## API calls & signing
	def generateSignature(self, params):
		return hmac.new(self.secret.encode("utf-8"), urllib.parse.urlencode(params).encode("utf-8"), hashlib.sha256).hexdigest();
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def call(self, path, params=None, type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		
		params["timestamp"] = int(time.time()*1000);
		params["signature"] = self.generateSignature(params);
		headers = {"X-MBX-APIKEY":self.key};
		
		if type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
		elif type == "POST":
			res = requests.post(self.url+path, data=params, headers=headers);
		elif type == "DELETE":
			res = requests.delete(self.url+path, data=params, headers=headers);
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		try:
			res = self.get("exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return list({x["baseAsset"].upper() for x in res["symbols"]});
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return list({x["symbol"] for x in res["symbols"]});
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		
		precision_price = {};
		precision_amount = {};
		for symbol in res["symbols"]:
			precision_price[symbol["symbol"]] = Decimal(symbol["quotePrecision"]);
			precision_amount[symbol["symbol"]] = Decimal(symbol["baseAssetPrecision"]);
				
		return precision_amount, precision_price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("account", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
			
		return {x["asset"].upper():(Decimal(str(x["free"]))+Decimal(str(x["locked"]))) for x in res["balances"] if (Decimal(str(x["free"]))+Decimal(str(x["locked"]))) > 0.0};
	
	def setDepositAddresses(self, new_addresses):
		self.info(f"setDepositAddress() call");
		
		with self.deposit_addresses_lock:
			self.deposit_addresses = {(self.getLocalSymbol(symbol) if self.getLocalSymbol(symbol) is not None else symbol):address for symbol,address in new_addresses.items()};
			self.info(f"\tdeposit addresses updated: {self.deposit_addresses}");
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		with self.deposit_addresses_lock:
			if symbol not in self.deposit_addresses:
				raise NoDepositAddressError(f"No deposit address for {symbol} specified");
			
			return self.deposit_addresses[symbol];
	
	def generateDepositAddress(self, symbol):
		self.info(f"generateDepositAddress({symbol}) call");
		
		raise NotImplementedError(f"Bitrue exchange has no generateDepositAddress API; please specify the deposit address on dashboard");
		
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		
		raise ManualWithdrawRequiredError(f"Withdraw function is not supported by Bitrue");
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "GTC";
		elif type == "fok":
			order_type = "FOK";
		elif type == "ioc":
			order_type = "IOC";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if symbol not in self.precision_amount:
			self.error(f"\tcall fail: invalid amount precision for {_symbol}");
			raise KeyError(f"invalid amount precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.error(f"\tcall fail: invalid price precision for {_symbol}");
			raise KeyError(f"invalid price precision for {_symbol}");
		
		# amount = round(Decimal(str(amount)), self.precision_amount[symbol]);
		# price = round(Decimal("{0:f}".format(price)), self.precision_price[symbol]);
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"symbol":symbol,
			"side":"BUY" if amount > 0 else "SELL",
			"type":"LIMIT",
			"timeInForce":order_type,
			"price":"{0:f}".format(price),
			"quantity":"{0:f}".format(abs(amount))
		}
		
		start = time.time();
		try:
			res = self.call("order", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = abs(amount);
		order_id = res["orderId"];
		
		if order_type == "FOK" or order_type == "IOC":
			if time.time() - start < 0.5:
				time.sleep(0.5+start-time.time());
				
			try:
				self.call("order", params={"symbol":symbol, "orderId":order_id}, type="DELETE");
			except CallError as ce:
				self.error(f"\tcall fail: {str(ce)}");
				# raise;
		
		time.sleep(0.1);
		order_info = self.getOrderInfo(symbol, order_id);
		self.info(order_info);
		
		try: amount = Decimal(order_info["executedQty"]);
		except: amount = Decimal();
		
		self._traded = True;
		return amount;
	
	def getOrderInfo(self, _symbol, order_id):
		self.info(f"getOrderInfo({_symbol}, {order_id}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"symbol":symbol,
			"orderId":order_id
		};
		
		try:
			res = self.call(f"order", params=params, type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	## WEBSOCKET FUNCTIONS
	def subscribe(self, _symbol, type="orderbook", i=0):
		self.info(f"subscribe({_symbol}, {type}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if self.ws is None or self.ws.sock is None or not self.ws.sock.connected:
			if i >= 5:
				self.info(f"\tsubscribe fail: websocket is not connected");
				raise ConnectionError("websocket is not connected");
			
			time.sleep(1);
			return self.subscribe(_symbol, type, i=i+1);
		
		type = type.lower();
		if [_symbol, type] in self.subscribed:
			self.info(f"\texchange is already subscribed to {_symbol} as {type}; skipping...");
			return;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"event":"sub", "params":{"channel":f"market_{symbol.lower()}_depth_step0", "cb_id":symbol.lower()}}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"event":"sub", "params":{"channel":f"market_{symbol.lower()}_ticker", "cb_id":symbol.lower()}}));
			
		else:
			self.info(f"\tsubscribe fail: invalid subscribe type '{type}'")
			raise ValueError(f"invalid subscribe type '{type}'");
		
		return True;
	
	def unsubscribe(self, _symbol, type="orderbook"):
		self.info(f"unsubscribe({_symbol}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tunsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		subscribe_data = [_symbol, type];
		if subscribe_data not in self.subscribed:
			self.info(f"\t{subscribe_data} not in list of known subscriptions");
			raise ValueError(f"{subscribe_data} not in the list of known subscriptions");
		
		self.info(f"\tunsubscribing from [symbol: {_symbol}]");
		
		if type == "ticker":
			self.ws.send(json.dumps({"event":"unsub", "params":{"channel":f"market_{symbol.lower()}_ticker", "cb_id":symbol.lower()}}));
		else:
			self.ws.send(json.dumps({"event":"unsub", "params":{"channel":f"market_{symbol.lower()}_depth_step0", "cb_id":symbol.lower()}}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOpenAccount(self):
		Exchange.onOpenAccount(self);
		
		self.ping_thread["private"] = Thread(target=self._ping, args=(self.ws_account, "private"));
		self.ping_thread["private"].daemon = True;
		self.ping_thread["private"].start();
		
		timestamp = int(time.time()*1000);
		args = {
			"key":self.key,
			"time":timestamp,
			"sign":hmac.new(self.secret.encode("utf-8"), f"{str(timestamp)}websocket_login".encode("utf-8"), hashlib.sha256).hexdigest()
		};
		
		self.ws_account.send(json.dumps({"op":"login", "args":args}));
	
	def onNotification(self, message):
		if message["event_rep"] == "subed": # we just subscribed
			symbol = message["channel"].split("_")[1];
			symbol = symbol.upper();
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.info(f"[ERROR] failed to find general symbol for {symbol}; can't properly handle subscription");
				return;
				
			self.info(f"handling subscription - {_symbol}");
		
		else: # we just unsubscribed
			symbol = message["channel"].split("_")[1];
			symbol = symbol.upper();
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.info(f"[ERROR] failed to find general symbol for {symbol}; can't properly handle subscription");
				return;
			
			self.info(f"handling unsubscription - {_symbol}");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
	
	def onTicker(self, message):
		symbol = message["channel"].split("_")[1];
		symbol = symbol.upper();
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"[ERROR] failed to find general symbol for {symbol}; can't handle ticker update");
			return;
		
		if [_symbol, "ticker"] not in self.subscribed:
			self.info(f"[WARNING] could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			return;
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = {"bid":Decimal(str(message["tick"]["close"])), "ask":Decimal(str(message["tick"]["close"]))}
	
	def onOrderBook(self, message):
		symbol = message["channel"].split("_")[1];
		symbol = symbol.upper();
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"[ERROR] failed to find general symbol for {symbol}; can't handle orderbook update");
			return;
		
		if [_symbol, "orderbook"] not in self.subscribed:
			self.info(f"[WARNING] could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			return;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		data = message["tick"];
		
		asks = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["asks"]};
		bids = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["buys"]};
		
		self.setOrderBook(symbol, asks, bids, update_time=message["ts"]);
	
	def onMessage(self, message):
		try:
			message = gzip.decompress(message).decode("utf-8");
			message = json.loads(message);
			
			if "ping" in message:
				self.ws.send(json.dumps({"pong":message["ping"]}));
				return;
			
			if "event_rep" in message:
				return self.onNotification(message);
			
			if "tick" in message and "channel" in message and "ticker" in message["channel"]:
				return self.onTicker(message);
			
			if "tick" in message and "channel" in message and "depth" in message["channel"]:
				return self.onOrderBook(message);
			
			if "tick" in message:
				return;
			
			self.info(f"[INFO] unexpected/unknown message: {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if "type" not in message:
				return;
			
			if message["type"] == "pong":
				self.info("received private pong");
				return;
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	
	## UTIL FUNCTIONS
	def queueTrade(self, _symbol, native_price, token_amount):
		res = Exchange.queueTrade(self, _symbol, native_price, token_amount);
		if not res: return res;
		
		if self.trade_queue_thread is None:
			self.trade_queue_thread = Thread(target=self._tradeQueueFun);
			self.trade_queue_thread.daemon = True;
			self.trade_queue_thread.start();
		
		return True;