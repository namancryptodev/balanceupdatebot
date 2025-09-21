import time, json, traceback;
import requests, websocket;
import hashlib, hmac;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Ftx(Exchange):
	def __init__(self, info={}):
		Exchange.__init__(self,
            exchange_name ="ftx",
			url = "https://ftx.com/api/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True
		);
		
		# self._startOrderBookThreads();
		# self.ping_thread = {"public":None, "private":None};
		
		# PUBLIC
		# self.ws = websocket.WebSocketApp("wss://ftx.com/ws/", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		# self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		# self.ws_thread.start();
		
		# self.wallet_update_thread = Thread(target=self._walletUpdateFun);
		# self.wallet_update_thread.start();
		
	def _ping(self, ws, type):
		last_update = time.time();
		try:
			while ws.sock.connected:
				time.sleep(0.5);
				if time.time() - last_update < 15.0: continue;
				
				ws.send(json.dumps({"op":"ping"}));
				last_update = time.time();
		except:
			self.log(f"[ERROR] {type} ping function; {traceback.format_exc()}");
		
		self.ping_thread[type] = None;
	
	
	## API calls & signing
	def generateHeaders(self, path, params, type):
		timestamp = str(int(time.time()*1000));
		
		toSign = timestamp + type + "/api/" + path;
		if type == "GET" and len(params) > 0:
			toSign += "?" + urllib.parse.urlencode(params);
		elif type == "POST" and len(params) > 0:
			toSign += json.dumps(params);
		
		sign = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).hexdigest();
	
		return {
			"FTX-KEY":self.key,
			"FTX-TS":timestamp,
			"FTX-SIGN":sign
		};
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			data = res.json();
			if "success" in data and data["success"]:
				return data["result"];
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def call(self, path, params=None, type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		
		if type == "GET":
			res = requests.get(self.url+path, params=params, headers=self.generateHeaders(path, params, type));
		elif type == "POST":
			res = requests.post(self.url+path, json=params, headers=self.generateHeaders(path, params, type));
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			data = res.json();
			if "success" in data and data["success"]:
				return data["result"];
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.log("getCurrencies() call");
	
		try:
			res = self.get("markets");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = set();
		for symbol in res:
			if symbol["type"] == "future": continue;
			
			currencies.add(symbol["baseCurrency"]);
			currencies.add(symbol["quoteCurrency"]);
		
		return list(currencies);
	
	def getSymbols(self):
		self.log("getSymbols() call");
		
		try:
			res = self.get("markets");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["name"] for x in res if x["type"] == "spot"];
	
	def getFilters(self):
		self.log("getFilters() call");
		
		try:
			res = self.get("api/v3/exchangeInfo");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		lot_sizes = {};
		price_filters = {};
		for symbol in res["symbols"]:
			for filter in symbol["filters"]:
				if filter["filterType"] == "LOT_SIZE":
					lot_size = filter["stepSize"];
					lot_size = lot_size.rstrip('0').rstrip('.') if '.' in lot_size else lot_size;
					lot_sizes[symbol["symbol"]] = Decimal(lot_size);
					
				elif filter["filterType"] == "PRICE_FILTER":
					price_filter = filter["tickSize"];
					price_filter = price_filter.rstrip('0').rstrip('.') if '.' in price_filter else price_filter;
					price_filters[symbol["symbol"]] = Decimal(price_filter);
				
		return lot_sizes, price_filters;
	
	def getWallets(self):
		self.log("getWallets() call");
		
		try:
			res = self.call("wallet/balances", type="GET");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["coin"].upper():Decimal(str(x["free"])) for x in res if Decimal(str(x["free"])) > 0.0};
	
	def getDepositAddress(self, _symbol):
		self.log(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		method = "erc20";
		# method = "trx";
		
		try:
			res = self.call(f"wallet/deposit_address/{symbol}?method={method}", type="GET");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def generateDepositAddress(self, symbol):
		self.log(f"generateDepositAddress({symbol}) call");
		
		return self.getDepositAddress(symbol);
		
	def withdraw(self, _symbol, amount, address):
		self.log(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"coin":symbol,
			"address":address,
			"size":str(amount)
		}
		
		try:
			res = self.call("wallet/withdrawals", params=params, type="POST");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["status"] != "cancelled", Decimal(str(res["size"]));
		
	def order(self, _symbol, price, amount, type="fok"):
		self.log(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "GTC";
		elif type == "fok":
			order_type = "FOK";
		
		if order_type is None:
			self.log(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.log(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"market":symbol,
			"side":"buy" if amount > 0 else "sell",
			"price":"{0:f}".format(price),
			"size":"{0:f}".format(abs(amount)),
			"type":"limit",
			"reduceOnly":False,
			"ioc":True if order_type == "FOK" else False,
			"postOnly":False,
			"clientId":None
		}
		
		try:
			res = self.call("orders", params=params, type="POST");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		time.sleep(0.1);
		order_id = res["id"];
		order_info = self.getOrderInfo(order_id);
		
		filled = Decimal(str(order_info["filledSize"]));
		remaining = Decimal(str(order_info["remainingSize"]));
		amount = Decimal(str(order_info["size"]));
		
		success = filled == amount;
		if success:
			amount = filled;
		else:
			amount = Decimal();
		
		if success:
			fills = self.getOrderFills(order_id);
			
			for fill in fills:
				if fill["feeCurrency"] != token: continue;
				amount -= Decimal(str(fill["fee"]));
		
		return success, amount;
	
	def getOrderInfo(self, order_id):
		self.log(f"getOrderInfo({order_id}) call");
		
		try:
			res = self.call(f"orders/{order_id}", type="GET");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getOrderFills(self, order_id):
		self.log(f"getOrderFills({order_id}) call");
		
		try:
			res = self.call(f"fills", params={"orderId":order_id}, type="GET");
		except CallError as ce:
			self.log(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	## WEBSOCKET FUNCTIONS
	def subscribe(self, _symbol, type="orderbook", i=0):
		self.log(f"subscribe({_symbol}, {type}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.log(f"\tsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
			
		if symbol not in self.symbols:
			self.log(f"\tsubscribe fail: invalid exchange symbol {symbol}");
			raise ValueError(f"invalid exchange symbol {symbol}");
		
		if self.ws is None or self.ws.sock is None or not self.ws.sock.connected:
			if i >= 5:
				self.log(f"\tsubscribe fail: websocket is not connected");
				raise ConnectionError("websocket is not connected");
			
			time.sleep(1);
			return self.subscribe(_symbol, type, i=i+1);
		
		type = type.lower();
		if [_symbol, type] in self.subscribed:
			self.log(f"\texchange is already subscribed to {_symbol} as {type}; skipping...");
			return;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"op":"subscribe", "market":symbol, "channel":"orderbook"}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"op":"subscribe", "market":symbol, "channel":"ticker"}));
			
		else:
			self.log(f"\tsubscribe fail: invalid subscribe type '{type}'")
			raise ValueError(f"invalid subscribe type '{type}'");
		
		return True;
	
	def unsubscribe(self, _symbol, type="orderbook"):
		self.log(f"unsubscribe({_symbol}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.log(f"\tunsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		subscribe_data = [_symbol, type];
		if subscribe_data not in self.subscribed:
			self.log(f"\t{subscribe_data} not in list of known subscriptions");
			raise ValueError(f"{subscribe_data} not in the list of known subscriptions");
		
		self.log(f"\tunsubscribing from [symbol: {_symbol}]");
		self.ws.send(json.dumps({"op":"unsubscribe", "market":symbol, "channel":type}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.log(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.log(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		self.ping_thread["public"] = Thread(target=self._ping, args=(self.ws, "public"));
		self.ping_thread["public"].daemon = True;
		self.ping_thread["public"].start();
		
		Exchange.onOpen(self);
	
	def onNotification(self, message):
		if message["type"] == "subscribed": # we just subscribed
			symbol = message["market"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.log(f"[ERROR] failed to find general symbol for {symbol}; can't properly handle subscription");
				return;
				
			self.log(f"handling subscription - {_symbol}");
		
		else: # we just unsubscribed
			symbol = message["market"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.log(f"[ERROR] failed to find general symbol for {symbol}; can't properly handle subscription");
				return;
			
			self.log(f"handling unsubscription - {_symbol}");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.log(f"\tremoved {symbol} from ticker data");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.log(f"\tremoved {symbol} from orderbook");
	
	def onTicker(self, message):
		symbol = message["market"];
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.log(f"[ERROR] failed to find general symbol for {symbol}; can't handle ticker update");
			return;
		
		if [_symbol, "ticker"] not in self.subscribed:
			self.log(f"[WARNING] could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.log(f"\tremoved {symbol} from ticker data");
			
			return;
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.log(f"onTicker() callback for {symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = {"bid":Decimal(str(message["data"]["bid"])), "ask":Decimal(str(message["data"]["ask"]))}
	
	def onOrderBook(self, message):
		symbol = message["market"];
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.log(f"[ERROR] failed to find general symbol for {symbol}; can't handle orderbook update");
			return;
		
		if [_symbol, "orderbook"] not in self.subscribed:
			self.log(f"[WARNING] could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.log(f"\tremoved {symbol} from orderbook");
			
			return;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.log(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		data = message["data"];
		timestamp = data["time"]*1000;
		
		if message["type"] != "update":
			asks = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["asks"]};
			bids = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["bids"]};
			
			self.setOrderBook(symbol, asks, bids, update_time=timestamp);
		
		else:
			if len(data["asks"]) == 0 and len(data["bids"]) == 0:
				return;
			
			asks = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["asks"]};
			bids = {Decimal(str(x[0])):Decimal(str(x[1])) for x in data["bids"]};
			
			self.updateOrderBook(symbol, asks, bids, update_time=timestamp);
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "type" not in message:
				return;
			
			if message["type"] == "pong":
				return;
			
			if "subscribed" in message["type"]:
				return self.onNotification(message);
			
			if message["type"] == "update" and message["channel"] == "ticker":
				return self.onTicker(message);
			
			if message["channel"] == "orderbook":
				return self.onOrderBook(message);
			
			self.print(f"[INFO] unexpected/unknown message: {message}");
			
		except Exception as e:
			self.print(f"[ERROR] {traceback.format_exc()}");
	
	
	## UTIL FUNCTIONS
	def queueTrade(self, _symbol, native_price, token_amount):
		res = Exchange.queueTrade(self, _symbol, native_price, token_amount);
		if not res: return res;
		
		if self.trade_queue_thread is None:
			self.trade_queue_thread = Thread(target=self._tradeQueueFun);
			self.trade_queue_thread.daemon = True;
			self.trade_queue_thread.start();
		
		return True;