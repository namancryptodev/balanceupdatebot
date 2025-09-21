import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Kraken(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			
   			exchange_name ="kraken",
      		url = "https://api.kraken.com/0/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			depth_limit = 100,
			direct_deposit = True,
			logger = logger
		);
		
		# self.symbols = {}; # for WS symbols
		self.address_mappings = {};
		
		self.precision_amount, self.precision_price = self.getFilters();
		self.fillWSSymbols();
		
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws.kraken.com", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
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
	def generateHeaders(self, path, data):
		path = f"/0/{path}";
		nonce = int(time.time()*1000);
		data["nonce"] = nonce;
		
		postdata = urllib.parse.urlencode(data);
		
		encoded = (str(data["nonce"]) + postdata).encode();
		message = path.encode() + hashlib.sha256(encoded).digest();
		
		signature = hmac.new(base64.b64decode(self.secret), message, hashlib.sha512);
		sigdigest = base64.b64encode(signature.digest()).decode();
		
		return {
			"API-Key":self.key,
			"API-Sign":sigdigest
		};
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			data = res.json();
			if "error" not in data:
				raise ERROR_MAPPING[-1](data);
			
			if len(data["error"]) != 0:
				raise ERROR_MAPPING[-1](data);
			
			return data["result"];
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def call(self, path, params=None):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		headers = self.generateHeaders(path, params);
		
		res = requests.post(self.url+path, data=params, headers=headers);
		if res.status_code == 200:
			data = res.json();
			if "error" not in data:
				raise ERROR_MAPPING[-1](data);
			
			if len(data["error"]) != 0:
				raise ERROR_MAPPING[-1](data);
			
			return data["result"];
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("public/Assets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return list(res.keys());
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("public/AssetPairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return list(res.keys());
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("public/Ticker");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			k:{
				"last":Decimal(v["c"][0]),
				"ask":Decimal(v["a"][0] or 0),
				"bid":Decimal(v["b"][0] or 0),
				"volume":Decimal(v["v"][1])*Decimal(v["c"][0])
			}
		for k,v in res.items()};
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("public/AssetPairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		precision_amount = {};
		precision_price = {};
		
		for pair,data in res.items():
			precision_amount[pair] = Decimal(data["lot_decimals"]);
			precision_price[pair] = Decimal(data["pair_decimals"]);
		
		return precision_amount, precision_price;
	
	def fillWSSymbols(self):
		self.info("fillWSSymbols() call");
		
		try:
			res = self.get("public/AssetPairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for k,v in res.items():
			if "wsname" not in v: continue;
			self.addSymbolMapping(k+"-ws", v["wsname"]);
			# self.symbols.append(v["wsname"]);
		
		return;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("private/Balance");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {k:Decimal(v) for k,v in res.items() if Decimal(v) > Decimal()};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		methods = self.getDepositMethods(symbol);
		method = None;
		
		if len(methods) == 1:
			method = methods[0]["method"];
		else:
			for m in methods:
				if "ERC20" in m["method"]:
					method = m["method"];
		
		if method is None:
			raise InvalidDepositMethodError(f"Could not find a proper deposit method for {symbol}; methods found: {methods}");
		
		try:
			res = self.call("private/DepositAddresses", params={"asset":symbol, "method":method});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res:
			if int(address["expiretm"]) == 0 or int(address["expiretm"]) - time.time() > 86400:
				return address["address"];
		
		return self.generateDepositAddress(symbol);
	
	def generateDepositAddress(self, _symbol, method=None):
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		if method is None:
			methods = self.getDepositMethods(symbol);
			method = None;
			
			if len(methods) == 1:
				method = methods[0]["method"];
			else:
				for m in methods:
					if "ERC20" in m["method"]:
						method = m["method"];
			
			if method is None:
				raise InvalidDepositMethodError(f"Could not find a proper deposit method for {symbol}; methods found: {methods}");
		
		try:
			res = self.call("private/DepositAddresses", params={"asset":symbol, "method":method, "new":True});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res:
			if address["new"]:
				return address["address"];
		
		if len(res) == 0:
			raise GenerateDepositAddressError(f"Failed to generate deposit address for {symbol}; unknown error, result: {res}");
		
		return res[0]["address"];
	
	def getDepositMethods(self, _symbol):
		self.info(f"getDepositMethods({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("private/DepositMethods", params={"asset":symbol.upper()});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		self.info(f"\twithdrawal requested for {_symbol}");
		self.info(f"\tmapped addresses: {self.address_mappings}");
		
		address_name = self.address_mappings[_symbol] if _symbol in self.address_mappings else None;
		if address_name is None:
			raise InvalidWithdrawalAddressError(f"Could not find valid withdrawal address for {_symbol}");
		
		self.info(f"\trequesting withdrawal to address: {address_name}");
		
		withdrawal_info = self.getWithdrawalInformation(_symbol, amount, address);
		
		params = {
			"asset":symbol,
			"amount":str(amount),
			"key":address_name
		};
		
		try:
			res = self.call("private/Withdraw", params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return len(res["refid"]) > 0, Decimal(withdrawal_info["amount"]);
	
	def getWithdrawalInformation(self, _symbol, amount, address):
		self.info(f"getWithdrawalInformation({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		address_name = self.address_mappings[_symbol] if _symbol in self.address_mappings else None;
		if address_name is None:
			raise InvalidWithdrawalAddressError(f"Could not find valid withdrawal address for {_symbol}");
		
		params = {
			"asset":symbol,
			"amount":str(amount),
			"key":address_name
		}
		
		try:
			res = self.call("private/WithdrawInfo", params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = type.lower();
		if order_type is None:
			self.info(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if symbol not in self.precision_amount:
			self.info(f"\tcall fail: invalid amount precision for {_symbol}");
			raise KeyError(f"invalid amount precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.info(f"\tcall fail: invalid price precision for {_symbol}");
			raise KeyError(f"invalid price precision for {_symbol}");
		
		# amount = round(Decimal(str(amount)), self.precision_amount[symbol]);
		# price = round(Decimal("{0:f}".format(price)), self.precision_price[symbol]);
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"ordertype":"limit",
			"type":"buy" if amount > Decimal() else "sell",
			"pair":symbol,
			"price":"{0:f}".format(price),
			"volume":"{0:f}".format(abs(amount))
			# "stptype":"cancel-both"
		}
		
		if order_type in ["fok", "ioc"]:
			params["timeinforce"] = "IOC";
		
		try:
			res = self.call("private/AddOrder", params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.info(f"order res: {res}");
		order_ids = res["txid"];
		trades_finished = {};
		
		while len(order_ids) > 0:
			time.sleep(0.5);
			
			trades = self.getOrderTrades(symbol, order_ids);
			self.info(f"trades found: {trades}");
			
			for id,data in trades.items():
				if data["status"] not in ["pending", "open"]:
					trades_finished[id] = data;
					order_ids.remove(id);
					self.info(f"processing trade {id} - {data}");
		
		amount = Decimal();
		for id,data in trades_finished.items():
			amount += Decimal(data["vol_exec"]);
		
		self._traded = True;
		return amount;
	
	def getOrderTrades(self, _symbol, order_ids):
		self.info(f"getOrderTrades({_symbol}, {order_ids}) call");
		
		symbol = self.getLocalSymbol(_symbol)
		if symbol is None:
			self.info(f"\tunknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"txid":order_ids if type(order_ids) == str else ",".join(order_ids)
		};
		
		try:
			res = self.call(f"private/QueryOrders", params=params);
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
		
		_symbol_ws = symbol+"-ws";
		symbol_ws = self.getLocalSymbol(_symbol_ws);
		if symbol_ws is None:
			self.info(f"\tsubscribe fail: unknown WS symbol {_symbol_ws}");
			raise ValueError(f"unknown WS symbol {_symbol_ws}");
		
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
			self.ws.send(json.dumps({"event":"subscribe", "pair":[symbol_ws], "subscription":{"name":"book", "depth":100}}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"event":"subscribe", "pair":[symbol_ws], "subscription":{"name":"ticker"}}));
			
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
		
		_symbol_ws = symbol+"-ws";
		symbol_ws = self.getLocalSymbol(symbol+"-ws");
		if symbol_ws is None:
			self.info(f"\tunsubscribe fail: could not find local WS symbol for {_symbol_ws}");
			raise ValueError(f"could not find local WS symbol for {_symbol_ws}");
		
		subscribe_data = [_symbol, type];
		if subscribe_data not in self.subscribed:
			self.info(f"\t{subscribe_data} not in list of known subscriptions");
			raise ValueError(f"{subscribe_data} not in the list of known subscriptions");
		
		self.info(f"\tunsubscribing from symbol {_symbol}");
		if type == "orderbook":
			self.ws.send(json.dumps({"event":"unsubscribe", "pair":[symbol_ws], "subscription":{"name":"book", "depth":100}}));
		elif type == "ticker":
			self.ws.send(json.dumps({"event":"unsubscribe", "pair":[symbol_ws], "subscription":{"name":"ticker"}}));
		
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onTicker(self, message):
		symbol_ws = message[-1];
		data = message[1];
		asks = data["a"];
		bids = data["b"];
		
		_symbol_ws = self.getGeneralSymbol(symbol_ws);
		if _symbol_ws is None:
			self.error(f"failed to find general WS symbol for {symbol_ws}; can't handle ticker update");
			return;
		
		symbol = _symbol_ws.replace("-ws", "");
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"failed to find general symbol for {symbol}; can't handle ticker update");
			return;
		
		if [_symbol, "ticker"] not in self.subscribed:
			self.warning(f"could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			return;
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = {"bid":Decimal(bids[0]), "ask":Decimal(asks[0])};
	
	def onOrderBook(self, message):
		symbol_ws = message[-1];
		data = message[1:-2];
		
		_symbol_ws = self.getGeneralSymbol(symbol_ws);
		if _symbol_ws is None:
			self.error(f"failed to find general WS symbol for {symbol_ws}; can't handle orderbook update");
			return;
		
		symbol = _symbol_ws.replace("-ws", "");
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"failed to find general symbol for {symbol}; can't handle orderbook update");
			return;
		
		if [_symbol, "orderbook"] not in self.subscribed:
			self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook data");
			
			return;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		if "as" in data[0]:
			asks = {Decimal(x[0]):Decimal(x[1]) for x in data[0]["as"]};
			bids = {Decimal(x[0]):Decimal(x[1]) for x in data[0]["bs"]};
			
			self.setOrderBook(symbol, asks, bids);
			return;
		
		for d in data:
			asks = {};
			bids = {};
			timestamp = None;
			
			if "a" in d:
				_asks = {Decimal(x[0]):Decimal(x[1]) for x in d["a"]};
				for x in d["a"][::-1]:
					if len(x) == 4:
						continue;
					
					timestamp = int(Decimal(x[2])*1000);
					break;
				
				asks.update(_asks);
			
			if "b" in d:
				_bids = {Decimal(x[0]):Decimal(x[1]) for x in d["b"]};
				for x in d["b"][::-1]:
					if len(x) == 4:
						continue;
					
					timestamp = int(Decimal(x[2])*1000);
					break;
				
				bids.update(_bids);
			
			if len(asks) == 0 and len(bids) == 0:
				continue;
			
			if timestamp is None:
				self.error("invalid timestamp");
			
			self.updateOrderBook(symbol, asks, bids, update_time=timestamp);

	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if type(message) == dict: # event message/notification
				if "event" in message and message["event"] == "heartbeat":
					return;
				
				return;
			
			event = message[-2];
			
			if event == "ticker":
				return self.onTicker(message);
			
			if "book" in event:
				return self.onOrderBook(message);
			
			self.info(f"[INFO] unexpected/unknown message: {message}");
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	
	## UTIL FUNCTIONS
	def queueTrade(self, _symbol, native_price, token_amount):
		res = Exchange.queueTrade(self, _symbol, native_price, token_amount);
		if not res: return res;
		
		if self.trade_queue_thread is None:
			self.trade_queue_thread = Thread(target=self._tradeQueueFun);
			self.trade_queue_thread.daemon = True;
			self.trade_queue_thread.start();
		
		return True;