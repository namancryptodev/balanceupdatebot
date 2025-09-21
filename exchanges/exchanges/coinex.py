import time, json, traceback;
import requests, websocket;
import hashlib, hmac, gzip;
import urllib.parse;
import base64;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Coinex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name="coinex",
			url = "https://api.coinex.com/v2",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger = logger
		);
		
		self.precision_amount, self.precision_price = self.getFilters();
		self.notifications = {};
		
		self.log_update_delay = 300;
		
		self._startOrderBookThreads();
		
	def _pingFun(self, ws):
		last_ping = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time()-last_ping < 20:
				continue;
			
			try:
				id = int(str(int(time.time()*1000))[-7:]);
				self.notifications[id] = ["ping", None, None];

				ws.send(json.dumps({"method":"server.ping", "id":id, "params":{}}));
				last_ping = time.time();
			except:
				last_ping += 3 # send again in 3 sec
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://socket.coinex.com/v2/spot", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	def startPrivateWS(self):
		return;
	
	## API calls & signing
	def get(self, path, params=None):
		if params is None: params = {};
		
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			res_json = res.json();
			if "code" in res_json and res_json["code"] == 0:
				return res_json["data"];
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def sign(self, _type, path, params, timestamp):
		_type = _type.upper();
		to_sign = f"{_type}/v2{path}";
		
		if _type == "GET":
			encoded_params = urllib.parse.urlencode(params);
		else:
			encoded_params = json.dumps(params);
		
		to_sign += encoded_params;
		to_sign += str(timestamp);
		return hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).hexdigest().lower();
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		timestamp = int(time.time()*1000);
		signature = self.sign(_type, path, params, timestamp);
		headers = {
			"X-COINEX-KEY":self.key,
			"X-COINEX-TIMESTAMP":str(timestamp),
			"X-COINEX-SIGN":signature
		};
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
		elif _type == "POST":
			res = requests.post(self.url+path, data=json.dumps(params), headers=headers);
		elif _type == "PUT":
			res = requests.put(self.url+path, data=json.dumps(params), headers=headers);
		elif _type == "DELETE":
			res = requests.delete(self.url+path, data=json.dumps(params), headers=headers);
		
		if res.status_code == 200:
			res_json = res.json();
			if "code" in res_json and res_json["code"] == 0:
				return res_json["data"];
		
		try: raise ERROR_MAPPING[res.status_code](res.json());
		except: raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("/spot/market");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = set();
		for x in res:
			currencies.add(x["base_ccy"]);
			currencies.add(x["quote_ccy"]);
		
		return currencies;
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("/spot/market");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["market"] for x in res];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		raise NotImplementedError("getTickers() not implemented for Coinex");
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("/spot/market");
		except Exception as e:
			self.error(f"\tcall fail: {str(e)}");
			raise;
		
		precision_amount = {};
		precision_price = {};
		
		for data in res:
			symbol = data["market"];
			
			precision_amount[symbol] = Decimal(data["base_ccy_precision"]);
			precision_price[symbol] = Decimal(data["quote_ccy_precision"]);
		
		return precision_amount, precision_price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("/assets/spot/balance", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["ccy"]:(Decimal(x["available"])+Decimal(x["frozen"])) for x in res};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		raise NotImplementedError("getDepositAddress not implemented for Coinex - requires chain");
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		raise NotImplementedError("generateDepositAddress not implemented for Coinex");
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		raise NotImplementedError("withdraw not implemented for Coinex - requires chain");
		
		# _symbol = _symbol.upper();
		# amount = Decimal(str(amount));
		
		# symbol = self.getLocalSymbol(_symbol);
		# if symbol is None: symbol = _symbol;
		
		# params = {
			# "ccy":symbol,
			# "amount":str(amount),
			# "to_address":address
		# };
		
		# try:
			# res = self.call("/assets/withdraw", params=params, _type="POST");
		# except CallError as ce:
			# self.error(f"\tcall fail: {str(ce)}");
			# raise;
		
		# self.withdrawal_fees = self.getWithdrawalFees();
		# try: fee = self.withdrawal_fees[symbol];
		# except: fee = Decimal("0");
		
		# return "withdrawalRequestsId" in res and res["withdrawalRequestsId"] is not None and res["withdrawalRequestsId"] > 0, amount-fee;
	
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		
		price = Decimal(str(price));
		amount = Decimal(str(amount));
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "limit";
		elif type == "fok":
			order_type = "fok";
		elif type == "ioc":
			order_type = "ioc";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if symbol not in self.precision_amount:
			self.error(f"\tcall fail: no quantity precision for {_symbol}");
			raise RuntimeError(f"no quantity precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.error(f"\tcall fail: no price precision for {_symbol}");
			raise RuntimeError(f"no price precision for {_symbol}");
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"market":symbol,
			"market_type":"SPOT",
			"side":"buy" if amount > 0 else "sell",
			"type":order_type,
			"price":"{0:f}".format(price),
			"amount":"{0:f}".format(abs(amount)),
			"stp_mode":"both"
		};
		
		try:
			res = self.call("/spot/order", params=params, _type="POST");
		except CallError as ce:
			ce_json = ce.json();
			if "code" in ce_json and ce_json["code"] not in [3621, 3109]: # 3621 == FOK fail, 3109 == not enough balance, skip error handling if FOK failed
				self.error(f"\tcall fail: {str(ce)}");
				raise;
		
		try: return Decimal(res["filled_amount"]);
		except: return Decimal();
	
	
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
		
		id = int(str(int(time.time()*1000))[-7:]);
		self.notifications[id] = ["sub", type, symbol];
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"method":"depth.subscribe", "id":id, "params":{"market_list": [[symbol, 50, "0", True]]}}));
			
		elif type == "ticker":
			channel = self.getChannel(_symbol);
			if channel is None:
				self.error(f"can't subscribe to {_symbol} ticker, no channel mapping");
				return;
			
			self.info(f"Ticker subscription {_symbol}, {symbol}, {channel}");
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"command":"subscribe", "channel":channel}));
		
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
		
		self.info(f"\tunsubscribing from symbol: {_symbol}");
		
		id = int(str(int(time.time()*1000))[-7:]);
		self.notifications[id] = ["unsub", type, symbol];
		
		if type == "orderbook":
			self.ws.send(json.dumps({"method": "depth.unsubscribe", "params": {"market_list": [symbol]}, "id":id}));
		else:
			pass;
			# self.ws.send(json.dumps({"method": "depth.unsubscribe", "params": {"market_list": [symbol]}, "id": id}));
		
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		Exchange.onOpen(self);
		
		if self.key == "" or self.secret == "":
			return;
		
		# sign to balance updates
		timestamp = int(time.time()*1000);
		sign = hmac.new(self.secret.encode(), str(timestamp).encode(), hashlib.sha256).hexdigest().lower();
		
		self.notifications[1337] = ["auth", None, None];
		
		request = {
			"id":1337,
			"method":"server.sign",
			"params": {
				"timestamp":timestamp,
				"access_id":self.key,
				"signed_str":sign
			}
		};
		
		self.ws.send(json.dumps(request));
	
	def onOrderBook(self, message):
		data = message["data"];
		symbol = data["market"];
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"failed to find general symbol for {symbol}; can't handle orderbook update");
			return;
		
		if not data["is_full"]:
			self.warning(f"orderbook update for {_symbol} is not \"full update\", skipping OB update...");
			return;
		
		if [_symbol, "orderbook"] not in self.subscribed:
			self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			return;
		
		asks = {Decimal(price):Decimal(amount) for price,amount in data["depth"]["asks"]};
		bids = {Decimal(price):Decimal(amount) for price,amount in data["depth"]["bids"]};
		
		self.setOrderBook(symbol, asks, bids);
			
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onNotification(self, message):
		id = message["id"];
		if id not in self.notifications:
			self.warning(f"received notification with ID {id}, but no notification with such ID was found");
			return;
		
		notif = self.notifications[id];
		notif_type = notif[0];
		notif_subtype = notif[1];
		notif_data = notif[2];
		
		if notif_subtype in ["orderbook", "ticker"]:
			notif_data = self.getGeneralSymbol(notif_data);
			if notif_data is None:
				notif_data = notif[2];
		
		if notif_type == "sub":
			self.info(f"handling subscription - {notif_data}");
		elif notif_type == "unsub":
			self.info(f"handling unsubscription - {notif_data}");
		elif notif_type == "auth":
			if message["code"] == 0:
				self.info("authenticated to private WS successfully, subscribing to balance updates");
				self.notifications[1338] = ["balance", None, None];
				self.ws.send(json.dumps({"method":"balance.subscribe", "id":1338, "params":{"ccy_list":[]}}));
			else:
				self.error(f"authentication to private WS failed: {message}");
		elif notif_type == "ping":
			pass;
			# self.info(f"handling pong - {notif}, {message}");
		elif notif_type == "balance":
			if message["code"] == 0:
				self.info("successfully subscribed to balance updates");
				self.updateWallet();
			else:
				self.error(f"failed to subscribe to balance updates, error: {message}");
		else:
			self.warning(f"unknown notification: {message}");
		
		del self.notifications[id];
	
	def onBalanceUpdate(self, message):
		data = message["data"]["balance_list"];
		for update in data:
			symbol = update["ccy"];
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.wallets[symbol] = Decimal(update["available"]) + Decimal(update["frozen"]);
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessage(self, message):
		try:
			message = gzip.decompress(message).decode("utf-8");
			message = json.loads(message);
			
			if "id" in message and message["id"] != None:
				return self.onNotification(message);
			
			if "method" in message:
				if message["method"] == "depth.update":
					return self.onOrderBook(message);
				elif message["method"] == "balance.update":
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