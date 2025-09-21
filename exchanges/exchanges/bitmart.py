import time, json, traceback;
import requests, websocket;
import hashlib, hmac, zlib;
import urllib.parse;
import base64;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bitmart(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name="bitmart",
			url = "https://api-cloud.bitmart.com/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger = logger
		);
		
		self.memo = info.get("memo", "");
		
		self._startOrderBookThreads();
		
	def _pingFun(self, ws):
		last_ping = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time()-last_ping < 15:
				continue;
			
			try:
				ws.send("ping");
				last_ping = time.time();
			except:
				last_ping += 3 # send again in 3 sec
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws-manager-compress.bitmart.com/api?protocol=1.1", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return False;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.info("Starting account WS...");
		self.ws_account = websocket.WebSocketApp("wss://ws-manager-compress.bitmart.com/user?protocol=1.1", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws_account,));
		ping_thread.daemon = True;
		ping_thread.start();
	
		
		return True;
	
	## API calls & signing
	def get(self, path, params=None):
		if params is None: params = {};
		
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			res_json = res.json();
			if "code" in res_json and res_json["code"] == 1000:
				return res_json["data"];
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def sign(self, params, timestamp):
		to_sign = f"{timestamp}#{self.memo}#{params}";
		return hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).hexdigest();
	
	def call(self, path, params=None, auth="SIGN", _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if len(self.memo) == 0:
			raise UnauthorizedError("No MEMO specified");
		
		if params is None: params = {};
		timestamp = int(time.time()*1000);
		
		headers = {
			"Content-Type":"application/json",
			"X-BM-TIMESTAMP":str(timestamp),
			"X-BM-KEY":self.key
		};
		
		if auth == "SIGN":
			headers["X-BM-SIGN"] = self.sign(json.dumps(params), timestamp);
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
		elif _type == "POST":
			res = requests.post(self.url+path, json=params, headers=headers);
		elif _type == "PUT":
			res = requests.put(self.url+path, json=params, headers=headers);
		elif _type == "DELETE":
			res = requests.delete(self.url+path, params=params, headers=headers);
		
		if res.status_code == 200:
			res_json = res.json();
			if "code" in res_json and res_json["code"] == 1000:
				return res_json["data"];
		
		try: raise ERROR_MAPPING[res.status_code](res.json());
		except: raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("spot/v1/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["id"] for x in res["currencies"]];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("spot/v1/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["symbols"];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("spot/quotation/v3/tickers");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x[0]: {
				"last":Decimal(x[1]),
				"ask":Decimal(x[10] or 0),
				"bid":Decimal(x[8] or 0),
				"volume":Decimal(x[3])
			}
			for x in res};
	
	
	def getFilters(self):
		self.info("getFilters() call");
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("spot/v1/wallet", _type="GET", auth="KEY");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["id"]:Decimal(x["available"]) for x in res["wallet"]};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		raise NotImplementedError("getDepositAddress not implemented for Bitmart");
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		raise NotImplementedError("generateDepositAddress not implemented for Bitmart");
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		raise NotImplementedError("withdraw not implemented for Bitmart - requires chain");
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		
		price = Decimal(str(price));
		amount = Decimal(str(amount));
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "limit";
		elif type == "fok":
			order_type = "ioc";
		elif type == "ioc":
			order_type = "ioc";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"symbol":symbol,
			"side":"buy" if amount > 0 else "sell",
			"type":order_type,
			"price":"{0:f}".format(price),
			"size":"{0:f}".format(abs(amount))
		};
		
		try:
			res = self.call("spot/v2/submit_order", params=params, _type="POST", auth="SIGN");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		order_id = res["order_id"];
		order_info = None;
		while order_info is None:
			time.sleep(0.25);
			
			order_info = self.getOrderInfo(order_id);
			if order_info["state"] == "new":
				order_info = None;
		
		self.info(order_info);
		
		try: return Decimal(order_info["filledSize"]);
		except: return Decimal();
	
	def getOrderInfo(self, order_id):
		self.info(f"order({order_id}) call");
		
		try:
			res = self.call("spot/v4/query/order", params={"orderId":order_id}, _type="POST", auth="SIGN");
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
			self.ws.send(json.dumps({"op":"subscribe", "args":[f"spot/depth50:{symbol}"]}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"op":"subscribe", "args":[f"spot/ticker:{symbol}"]}));
		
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
			return ValueError(f"looks like we are not subscribed to {_symbol}");
		
		self.info(f"\tunsubscribing from symbol: {subscribe_data}");
		
		if type == "orderbook":
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[f"spot/depth50:{symbol}"]}));
		else:
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[f"spot/ticker:{symbol}"]}));
		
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
		timestamp = str(int(time.time()*1000));
		signature = self.sign("bitmart.WebSocket", timestamp);
		
		args = [self.key, timestamp, signature];
		request = {"op":"login", "args":args};
		self.ws_account.send(json.dumps(request));
	
	def onTicker(self, message):
		pass;
	
	def onOrderBook(self, message):
		data = message["data"];
		
		for update in data:
			symbol = update["symbol"];
		
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle orderbook update");
				return;
		
			if [_symbol, "orderbook"] not in self.subscribed:
				self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
				
				if symbol in self.order_book:
					self.removeOrderBook(symbol);
					self.info(f"\tremoved {symbol} from orderbook");
				
				return;
		
			asks = {Decimal(price):Decimal(amount) for price,amount in update["asks"]};
			bids = {Decimal(price):Decimal(amount) for price,amount in update["bids"]};
			
			self.setOrderBook(symbol, asks, bids);
			
			if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
				self.info(f"onOrderBook() callback for {_symbol}");
				self.last_ob_update[symbol] = time.time();
	
	def onNotification(self, message):
		event = message["event"];
		topic = message.get("topic", "");
		
		if event == "subscribe":
			if "depth" in topic:
				symbol = topic.split(":")[1];
				_symbol = self.getGeneralSymbol(symbol);
				
				self.info(f"handling orderbook subscription - {_symbol}");
			elif "ticker" in topic:
				symbol = topic.split(":")[1];
				_symbol = self.getGeneralSymbol(symbol);
				
				self.info(f"handling ticker subscription - {_symbol}");
			elif "balance" in topic:
				self.info("successfully subscribed to balance updates");
		elif event == "unsubscribe":
			if "depth" in topic:
				symbol = topic.split(":")[1];
				_symbol = self.getGeneralSymbol(symbol);
				
				self.info(f"handling orderbook unsubscription - {_symbol}");
			elif "ticker" in topic:
				symbol = topic.split(":")[1];
				_symbol = self.getGeneralSymbol(symbol);
				
				self.info(f"handling ticker unsubscription - {_symbol}");
		elif event == "login":
			self.info("successfully authenticated to private WS, subscribing to wallet updates...");
			self.ws_account.send(json.dumps({"op": "subscribe", "args": ["spot/user/balance:BALANCE_UPDATE"]}));
		
		else:
			self.warning(f"unknown notification: {message}");
	
	def onBalanceUpdate(self, message):
		data = message["data"];
		
		for update in data:
			details = update["balance_details"];
			for detail in details:
				symbol = detail["ccy"];
				
				_symbol = self.getGeneralSymbol(symbol);
				if _symbol is None: _symbol = symbol.upper();
				
				self.wallets[symbol] = Decimal(detail["av_bal"]);
				self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessage(self, message):
		try:
			if message == "pong":
				# self.info("received pong");
				return;
			
			message = json.loads(message);
			
			if "event" in message:
				if message["event"] in ["subscribe", "unsubscribe"]:
					return self.onNotification(message);
			
			if "table" in message:
				if "ticker" in message["table"]:
					return self.onTicker(message);
				
				if "depth" in message["table"]:
					return self.onOrderBook(message);
			
			self.warning(f"unknown/unexpected message: {message}");
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
			
	def onMessageAccount(self, message):
		try:
			if type(message) != str:
				decompress = zlib.decompressobj(-zlib.MAX_WBITS);
				inflated = decompress.decompress(message);
				inflated += decompress.flush();
				message = inflated.decode("UTF-8");
			
			if message == "pong":
				# self.info("received private pong");
				return;
			
			message = json.loads(message);
			
			if "event" in message:
				return self.onNotification(message);
			
			if "table" in message:
				if "balance" in message["table"]:
					return self.onBalanceUpdate(message);
			
			self.warning(f"unknown/unexpected message: {message}");
		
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