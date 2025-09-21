import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import decimal;
import urllib.parse;
import random;

from threading import Thread, Lock;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

# websocket.enableTrace(True);

class Indodax(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			
   			exchange_name ="indodax",
      		url = "https://indodax.com/api/",
			url_auth = "https://indodax.com/tapi/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		# decimal.getcontext().prec = 84;
		
		# self.deposit_addresses = {};
		# self.deposit_addresses_lock = Lock();
		
		# self.withdrawal_secret = info.get("withdrawal_secret", "");
		
		self.addSymbolMapping("USDT-IDR-ticker", "usdt_idr");
		
		self.ws_ids = {};
		self.ws_pairs = {};
		self.ws_auth = False;
		
		self._startOrderBookThreads();
	
	def getOrderBook(self, _symbol, convert=None):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			return {"asks":[], "bids":[]};
		
		if "_idr" not in symbol:
			return Exchange.getOrderBook(self, _symbol, convert=convert);
	
		ob = Exchange.getOrderBook(self, _symbol, convert=None);
		if ob is None or "asks" not in ob or "bids" not in ob or len(ob["asks"]) == 0 or len(ob["bids"]) == 0:
			return ob;
		
		idr_price = self.getTicker("USDT-IDR-ticker");
		if idr_price is None:
			return {"asks":[], "bids":[]};
		
		if convert is None:
			return {
				"asks":[[x[0]/idr_price, x[1]] for x in ob["asks"]],
				"bids":[[x[0]/idr_price, x[1]] for x in ob["bids"]]
			};
		
		return {
			"asks":[[convert(x[0]/idr_price), convert(x[1])] for x in ob["asks"]],
			"bids":[[convert(x[0]/idr_price), convert(x[1])] for x in ob["bids"]]
		};
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws3.indodax.com/ws/", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.wallet_update_thread is not None:
			return;
		
		self.updateWallet();
		self.wallet_update_thread = Thread(target=self._walletUpdateFun);
		self.wallet_update_thread.start();
	
	
	## API calls & signing
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		self.error("[GET]", res.content);
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def call(self, path, params=None, type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		timestamp = int(time.time()*1000);
		params["method"] = path;
		params["timestamp"] = str(timestamp);
		params["recvWindow"] = str(timestamp+2000);
		
		rawParams = urllib.parse.urlencode(params);
		if rawParams is None:
			raise BadRequestError("invalid params provided");
		
		signature = hmac.new(self.secret.encode("utf-8"), rawParams.encode("utf-8"), hashlib.sha512).hexdigest();
		
		headers = {
			"Key":self.key,
			"Sign":signature
		};
		
		if type == "GET":
			res = requests.get(self.url_auth, params=rawParams, headers=headers);
		elif type == "POST":
			res = requests.post(self.url_auth, data=params, headers=headers);
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			data = res.json();
			if "success" in data and not data["success"]:
				raise CallError(data);
			
			data = res.json();
			return data["return"] if "return" in data else data;
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("pairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = set();
		for symbol in res:
			currencies.add(symbol["base_currency"].upper());
			currencies.add(symbol["traded_currency"].upper());
		
		return list(currencies);
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("pairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["ticker_id"] for x in res];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("ticker_all");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["tickers"];
	
	def getOrderBookAPI(self, _symbol):
		self.info(f"getOrderBookAPI({_symbol}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise ValueError(f"unknown symbol {_symbol}");
		
		symbol = symbol.replace("_", "");
		
		try:
			res = self.get(f"depth/{symbol}");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("getInfo", type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x.upper():Decimal(y) for x,y in res["balance"].items() if Decimal(y) > 0};
	
	def setDepositAddresses(self, new_addresses):
		self.info(f"setDepositAddress() call");
		
		with self.deposit_addresses_lock:
			self.deposit_addresses = {(self.getLocalSymbol(_symbol) if self.getLocalSymbol(_symbol) is not None else _symbol):address for _symbol,address in new_addresses.items()};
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
		
		raise NotImplementedError(f"Indodax exchange has no generateDepositAddress API; please specify the deposit address on dashboard");
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		symbol = symbol.lower();
		
		amount = amount.quantize(Decimal("0.00000001"), decimal.ROUND_DOWN);
		amount = format(amount, ".8f");
		
		signature = self._encodeWithdrawalRequest(address, str(amount), symbol);
		signature += str(int(time.time()));
		
		params = {
			"currency":symbol,
			"withdraw_address":address,
			"withdraw_amount":str(amount),
			"request_id":signature
		}
		
		try:
			res = self.call("withdrawCoin", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if "success" not in res:
			raise CallError(res);
		
		return bool(res["success"]), Decimal(res["amount_after_fee"]);
	
	def _encodeWithdrawalRequest(self, address, amount, symbol):
		request = f"{address}{amount}{symbol}";
		return hmac.new(self.withdrawal_secret.encode("utf-8"), request.encode("utf-8"), hashlib.sha512).hexdigest();
	
	def getWithdrawalFee(self, _symbol):
		self.info(f"getWithdrawalFee({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("withdrawFee", params={"currency":symbol.lower()}, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return Decimal(res["withdraw_fee"]);
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		price = Decimal(str(price));
		amount = Decimal(str(amount));
		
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
		
		type = "buy" if amount > 0 else "sell";
		amount = abs(amount);
		
		if "_idr" in symbol:
			idr_price = self.getTicker("USDT-IDR-ticker");
			if idr_price is None:
				raise ValueError(f"no ticker price for USDT-IDR available");
			
			price *= idr_price;
		
		params = {
			"pair":symbol,
			"type":type,
			"price":str(price)
		}
		
		if type == "sell":
			params[token.lower()] = str(amount);
		else:
			_,_quote = symbol.split("_");
			params[_quote] = str(amount*price);
		
		start = time.time();
		try:
			res = self.call("trade", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		order_id = res["order_id"];
		
		if order_type in ["FOK", "IOC"]:
			while time.time() - start < 1:
				time.sleep(0.5);
				
			try:
				self.call("cancelOrder", params={"pair":symbol, "order_id":order_id, "type":type}, type="POST");
			except CallError as ce:
				if ce.res["error"] != "invalid order.":
					self.error(f"\tcall fail: {str(ce)}");
					raise;
		
		order_info = self.getOrderInfo(symbol, order_id);
		trades = self.getOrderTrades(symbol, order_id);
		
		executed = Decimal();
		for trade in trades:
			executed += Decimal(trade[token.lower()]);
		
		if order_type == "FOK" and executed/amount < Decimal("0.5"):
			raise FOKFailError({"error":f"Failed to fully trade {symbol} on Indodax; traded {str(executed)} out of {str(amount)} ({str(executed/amount)}%)", "executed":str(executed), "total":str(amount)});
		
		self._traded = True;
		return executed;
	
	def getOrderInfo(self, _symbol, order_id):
		self.info(f"getOrderInfo({_symbol}, {order_id}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"pair":symbol,
			"order_id":order_id
		};
		
		try:
			res = self.call(f"getOrder", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["order"];
	
	def getOrderTrades(self, _symbol, order_id):
		self.info(f"getOrderTrades({_symbol}, {order_id}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"pair":symbol,
			"since":int(time.time()) - 60
		};
		
		try:
			res = self.call(f"tradeHistory", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x for x in res["trades"] if str(x["order_id"]) == str(order_id)];
		
	
	## WEBSOCKET FUNCTIONS
	def subscribe(self, _symbol, type="orderbook", i=0):
		self.info(f"subscribe({_symbol}, {type}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if not self.ws.sock.connected or not self.ws_auth:
			if i >= 15:
				self.info(f"\tsubscribe fail: websocket is not connected or authenticated");
				raise ConnectionError("websocket is not connected or authenticated");
			
			time.sleep(1);
			return self.subscribe(_symbol, type, i=i+1);
		
		type = type.lower();
		if [_symbol, type] in self.subscribed:
			self.info(f"\texchange is already subscribed to {_symbol} as {type}; skipping...");
			return;
			
		id = random.randint(1, 1000000);
		name = f"{type}-sub_{_symbol}";
		self.ws_ids[id] = name;
		
		symbol_ws = symbol.replace("_", "");
		self.ws_pairs[symbol_ws] = symbol;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			self.subscribed.append([_symbol, "orderbook"]);
			
			self.ws.send(json.dumps({"method":1, "id":id, "params":{"channel":f"market:order-book-{symbol_ws}"}}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			
			self.ws.send(json.dumps({"method":1, "id":id, "params":{"channel":f"chart:tick-{symbol_ws}"}}));
			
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
		self.subscribed.remove(subscribe_data);
			
		id = random.randint(1, 1000000);
		name = f"{type}-unsub_{_symbol}";
		self.ws_ids[id] = name;
		
		symbol_ws = symbol.replace("_", "");
		del self.ws_pairs[symbol_ws];
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
			
			self.ws.send(json.dumps({"method":2, "id":id, "params":{"channel":f"market:order-book-{symbol_ws}"}}));
		
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
			
			self.ws.send(json.dumps({"method":2, "id":id, "params":{"channel":f"chart:tick-{symbol_ws}"}}));
		
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		Exchange.onOpen(self);
		
		self.ws_auth = False;
		
		params = {
			"id":random.randint(0, 1000000),
			"params":{
				"token":"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJleHAiOjE5NDY2MTg0MTV9.UR1lBM6Eqh0yWz-PVirw1uPCxe60FdchR8eNVdsskeo"
			}
		};
		self.ws_ids[params["id"]] = "auth";
		self.ws.send(json.dumps(params));
		
		params = {"method": 7, "id": random.randint(0, 1000000)} # ping
		self.ws_ids[params["id"]] = "ping";
		self.ws.send(json.dumps(params));
	
	def onClose(self):
		self.ws_auth = False;
		Exchange.onClose(self);
	
	def onOrderBook(self, data):
		symbol_ws = data["pair"];
		if symbol_ws not in self.ws_pairs:
			self.error(f"Unknown pair {symbol_ws}");
			return;
		
		symbol = self.ws_pairs[symbol_ws];
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"Unknown pair {symbol}");
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		token,quote = symbol.split("_");
		
		asks = {Decimal(x["price"]):Decimal(x[f"{token}_volume"]) for x in data["ask"]};
		bids = {Decimal(x["price"]):Decimal(x[f"{token}_volume"]) for x in data["bid"]};
		
		self.setOrderBook(symbol, asks, bids);
	
	def onTicker(self, symbol_ws, data):
		if symbol_ws not in self.ws_pairs:
			self.error(f"Unknown pair {symbol_ws}");
			return;
		
		symbol = self.ws_pairs[symbol_ws];
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"Unknown pair {symbol}");
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {_symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = Decimal(str(data[2]));
		# self.warning(f"'{_symbol}' ticker updated to {self.ticker[symbol]}");
		
	def onMessage(self, message):
		try:
			messages = message.split("\n");
			messages = [json.loads(x) for x in messages if x != ""];
			
			for message in messages:
				if "id" in message:
					id = message["id"];
					if id not in self.ws_ids:
						self.warning(f"Received unknown WS message with id '{id}'; {message}");
						continue;
					
					message_type = self.ws_ids[id];
					del self.ws_ids[id];
					
					if message_type == "ping":
						continue;
					
					if message_type == "auth":
						self.info("Successfully authenticated to public WS");
						self.ws_auth = True;
						
						self.info(f"Trying to subscribe to USDT-IDR ticker...");
						self.subscribe("USDT-IDR-ticker", type="ticker");
						continue;
					
					if "orderbook-sub" in message_type:
						parts = message_type.split("_");
						_symbol = parts[1];
						self.info(f"Successfully subscribed to '{_symbol}' orderbook");
						
						res = self.getOrderBookAPI(_symbol);
						
						asks = [[Decimal(x[0]), Decimal(x[1])] for x in res["sell"]];
						bids = [[Decimal(x[0]), Decimal(x[1])] for x in res["buy"]];
						
						self.setOrderBook(_symbol, asks, bids);
						
						continue;
					
					if "orderbook-unsub" in message_type:
						parts = message_type.split("_");
						_symbol = parts[1];
						self.info(f"Successfully unsubscribed from '{_symbol}' orderbook");
						continue;
					
					if "ticker-sub" in message_type:
						parts = message_type.split("_");
						_symbol = parts[1];
						self.info(f"Successfully subscribed to '{_symbol}' ticker");
						
						symbol = self.getLocalSymbol(_symbol);
						if symbol is None:
							continue;
						
						tickers = self.getTickers();
						self.ticker[symbol] = Decimal(str(tickers[symbol]["last"]));
						
						# self.info(f"{symbol} ticker; {self.ticker[symbol]}");
						continue;
					
					if "ticker-unsub" in message_type:
						parts = message_type.split("_");
						_symbol = parts[1];
						self.info(f"Successfully unsubscribed from '{_symbol}' ticker");
						continue;
					
					self.warning(f"Received unexpected response with type '{message_type}'; {message}");
					continue;
				
				if "result" in message:
					res = message["result"];
					channel = res["channel"];
					data = res["data"]["data"];
					
					if ":order-book" in channel:
						self.onOrderBook(data);
						continue;
					
					if ":tick" in channel:
						x = channel.split("-");
						symbol_ws = x[1];
						self.onTicker(symbol_ws, data[0]);
						continue;
					
					self.warning(f"Unexpected message; {message}");
					
					continue;
					
				self.warning(f"Received unexpected WS message; {message}");
				
			
			# try:
				# message = json.loads(message);
			# except Exception as e:
				# print(str(e));
				# print(f"error: '{message}'");
			
			# print(f"message: '{message}'");
			
			return;
			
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
			
			self.warning(f"unexpected/unknown message: {message}");
			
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