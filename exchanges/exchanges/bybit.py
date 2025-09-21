import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import urllib.parse
import random;

from threading import Thread;
from decimal import Decimal;
from copy import copy;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bybit(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="bybit",
			url = "https://api.bybit.com/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
		
		self.ws_ping_thread = None;
		self.ping_targets = set();
		
		if self.key != "" and self.secret != "":
			account_info = self.getAccountInfo();
			account_type = account_info["unifiedMarginStatus"];
			self.__account_type = account_type;
			self._account_type = "SPOT" if account_type == 1 else "UNIFIED"
			self.info(f"Detected '{self._account_type} [{self.__account_type}]' account type.");
	
	def _pingFun(self, interval):
		last = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time() - last < interval:
				continue;
			
			last = time.time();
			
			for ws in copy(self.ping_targets):
				try:
					ws.send(json.dumps({"op":"ping"}));
				except:
					self.error(f"while sending ping");
					last -= (interval-2); # rollback to try again in 2 sec
			
		self.ws_ping_thread = None;
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://stream.bybit.com/v5/public/spot", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		self.ping_targets.add(self.ws);
		
		if self.ws_ping_thread is None:
			self.ws_ping_thread = Thread(target=self._pingFun, args=(20,));
			self.ws_ping_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.updateWallet();
		self.ws_account = websocket.WebSocketApp(f"wss://stream.bybit.com/v5/private", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		self.ping_targets.add(self.ws_account);
		
		if self.ws_ping_thread is None:
			self.ws_ping_thread = Thread(target=self._pingFun, args=(20,));
			self.ws_ping_thread.start();
	
	## API calls & signing
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		try:
			data = res.json();
			if res.status_code == 200:
				if "retCode" in data and data["retCode"] == 0:
					return data["result"];
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		try:
			data = res.json();
			if res.status_code == 200:
				if "retCode" in data and data["retCode"] == 0:
					return data["result"];
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def generateHeaders(self, timestamp, recv_window, signature):
		return {
			"X-BAPI-API-KEY":self.key,
			"X-BAPI-TIMESTAMP":timestamp,
			"X-BAPI-RECV-WINDOW":recv_window,
			"X-BAPI-SIGN":signature
		};
	
	def sign(self, params, timestamp, recv_window):
		rawParams = urllib.parse.urlencode(params);
		
		to_sign = f"{timestamp}{self.key}{recv_window}{rawParams}";
		return hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).hexdigest();
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if params is None: params = {};
		timestamp = str(int(time.time()*1000));
		recv_window = "5000";
		
		signature = self.sign(params, timestamp, recv_window);
		headers = self.generateHeaders(timestamp, recv_window, signature);
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
			
		elif _type == "POST":
			res = requests.post(self.url+path, data=params, headers=headers);
			
		# elif _type == "DELETE":
			# res = requests.delete(self.url+path, params=params, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200:
			if "retCode" in data and data["retCode"] == 0:
				return data["result"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("v5/market/instruments-info", params={"category":"spot"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return list(set(x["baseCoin"] for x in res["list"]));
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("v5/market/instruments-info", params={"category":"spot"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res["list"]];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("v5/market/instruments-info", params={"category":"spot"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		precision_amount = {};
		precision_price = {}
		
		for x in res["list"]:
			precision_amount[x["symbol"]] = Decimal(x["lotSizeFilter"]["basePrecision"]);
			precision_price[x["symbol"]] = Decimal(x["priceFilter"]["tickSize"]);
		
		return precision_amount, precision_price;
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("v5/market/tickers", params={"category":"spot"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"]: {
				"last":Decimal(x["lastPrice"]),
				"ask":Decimal(x["ask1Price"] or 0),
				"bid":Decimal(x["bid1Price"] or 0),
				"volume":Decimal(x["turnover24h"])
			}
			for x in res["list"]};
	
	def getAccountInfo(self):
		self.info("getAccountInfo() call");
		
		try:
			res = self.call("v5/account/info");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getWallets(self):
		self.info("getWallets() call");

		try:
			res = self.call("v5/account/wallet-balance", params={"accountType":self._account_type});
			# res = self.call("v5/asset/transfer/query-account-coins-balance", params={"accountType":self._account_type, "coin": coins});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["coin"]:Decimal(x["walletBalance"]) for x in res["list"][0]["coin"] if x["walletBalance"] != "0"};
		
	def getDepositAddress(self, _symbol):
		raise NotImplementedError(f"generateDepositAddress() is not implemented");
	
	def generateDepositAddress(self, _symbol):
		raise NotImplementedError(f"generateDepositAddress() is not implemented");
	
	def withdraw(self, _symbol, amount, address):
		raise NotImplementedError(f"withdraw() is not implemented");
		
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
			self.error(f"\tcall fail: no quantity precision for {_symbol}");
			raise RuntimeError(f"no quantity precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.error(f"\tcall fail: no price precision for {_symbol}");
			raise RuntimeError(f"no price precision for {_symbol}");
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		# amount = Decimal(str(amount)).quantize(self.precision_amount[symbol]);
		# price = Decimal("{0:f}".format(price)).quantize(self.precision_price[symbol]);
		
		params = {
			"category":"spot",
			"symbol":symbol,
			"side":"Buy" if amount > 0 else "Sell",
			"orderType":"Limit",
			"timeInForce":order_type,
			"qty":"{0:f}".format(round(abs(amount), 16)),
			"price":"{0:f}".format(round(price, 16))
		};
		
		try:
			res = self.call("v5/order/create", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self._traded = True;
		
		order_id = res["orderId"];
		order_info = None;
		
		start = time.time();
		while order_info is None and time.time()-start < 7:
			time.sleep(0.35);
			try:
				order_info = self.getOrderInfo(order_id);
				if order_info is None:
					continue;
				
				self.info(order_info);
				
				if "orderStatus" in order_info and order_info["orderStatus"] in ["New", "Untriggered", "PartiallyFilled"]:
					order_info = None;
				
				# if order_info.get("cumExecQty", "") == "":
					# order_info = None;
				
			except Exception as e:
				order_info = None;
				self.warning(str(e));
				self.warning(traceback.format_exc());
		
		fee = Decimal();
		try: executed = Decimal(order_info["cumExecQty"]);
		except: executed = Decimal();
		
		if amount > 0: # calculate fee on buy orders
			try:
				fee = Decimal(order_info["cumExecFee"]);
				self.info(f"found fee in order info; {fee}");
			except:
				try:
					fee_rate_ = self.getFeeRate(symbol);
					fee_rate = Decimal(fee_rate_["takerFeeRate"]);
					self.info(f"requested fee rate from API; {fee_rate}; ({fee_rate_})");
				except Exception as e:
					self.error(str(e))
					self.error(traceback.format_exc());
					fee_rate = 0;
				
				fee = executed * fee_rate;
				self.info(f"calculated fee based on fee rate; {fee}");
		
		return round(executed-fee, 8);
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		params = {
			"category":"spot",
			"orderId":str(orderid)
		};
		
		try:
			res = self.call("v5/order/history", params=params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		try: return res["list"][0];
		except: return None;
	
	def getFeeRate(self, _symbol):
		self.info(f"getFeeRate({_symbol}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"category":"spot",
			"symbol":symbol
		};
		
		try:
			res = self.call("v5/account/fee-rate", params=params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		try:
			if len(res["list"]) > 1:
				self.warning(f"Fee retrieved contains more than 1 field; {res['list']}");
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
		
		try: return res["list"][0];
		except: return None;
		
	
	# def getOrderInfo(self, _symbol, orderid):
		# self.info(f"getOrderInfo({_symbol}, {orderid}) call");
		
		# symbol = self.getLocalSymbol(_symbol);
		# if symbol is None:
			# self.error(f"\tcall fail: unknown symbol {_symbol}");
			# raise ValueError(f"unknown symbol {_symbol}");
		
		# params = {
			# "category":"spot",
			# "symbol":symbol,
			# "orderId":str(orderid)
		# };
		
		# try:
			# res = self.call("v5/order/realtime", params=params);
		# except CallError as ce:
			# self.error(f"\tcall fail: {str(ce)}");
			# raise;
		
		# try: return res["list"][0];
		# except: return None;
	
	# def getOrderInfo2(self, orderid):
		# self.info(f"getOrderInfo({orderid}) call");
		
		# params = {
			# "category":"spot",
			# "orderId":str(orderid)
		# };
		
		# try:
			# res = self.call("v5/order/realtime", params=params);
		# except CallError as ce:
			# self.error(f"\tcall fail: {str(ce)}");
			# raise;
		
		# return res;
	
	# def getOrderInfo4(self, orderid):
		# self.info(f"getOrderInfo4({orderid}) call");
		
		# params = {
			# "category":"spot",
			# "orderId":str(orderid)
		# };
		
		# try:
			# res = self.call("v5/execution/list", params=params);
		# except CallError as ce:
			# self.error(f"\tcall fail: {str(ce)}");
			# raise;
		
		# return res;
	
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
			
			self.ws.send(json.dumps({"op":"subscribe", "args":[f"orderbook.50.{symbol}"]}));
			
		elif type == "ticker":
			pass;
			
			# self.subscribed.append([_symbol, "ticker"]);
			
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
		
		self.info(f"\tunsubscribing from {_symbol}");
		
		if type == "orderbook":
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[f"orderbook.50.{symbol}"]}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOrderBook(self, message):
		symbol = message["data"]["s"];
		type = message["type"];
		timestamp = message["ts"];
		
		bids = {Decimal(x[0]):Decimal(x[1]) for x in message["data"]["b"]};
		asks = {Decimal(x[0]):Decimal(x[1]) for x in message["data"]["a"]};
		
		if type == "snapshot":
			self.setOrderBook(symbol, asks, bids, update_time=timestamp);
		else:
			self.updateOrderBook(symbol, asks, bids, update_time=timestamp);
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			_symbol = symbol;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onPong(self, message):
		return;
		# print("pong");
	
	def onNotification(self, message):
		return;
		# print("NOTIFY", message);
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "topic" in message:
				topic = message["topic"].split(".");
				if topic[0] == "orderbook":
					return self.onOrderBook(message);
			
			if "op" in message:
				if message["op"] == "ping":
					return self.onPong(message);
				
				if message["op"] == "subscribe":
					return self.onNotification(message);

			self.info("onMessage wallet value :", self.wallets);
			self.warning(f"Unexpected WS message received; {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onOpenAccount(self):
		if self.key == "" or self.secret == "":
			return;
		
		expiration = int(time.time() * 1000 + 1000);
		to_sign = f"GET/realtime{expiration}";
		
		signature = hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).hexdigest();
		self.ws_account.send(json.dumps({"op":"auth", "args":[self.key, expiration, signature]}));

	def onAuth(self, message):
		if "success" not in message or not message["success"]:
			return;
		
		self.ws_account.send(json.dumps({"op":"subscribe", "args":["wallet"]}));
	
	def onBalanceUpdate(self, message):
		for update in message["data"]:
			for data in update["coin"]:
				symbol = data["coin"];
				
				_symbol = self.getGeneralSymbol(symbol);
				if _symbol is None: _symbol = symbol.upper();
				
				self.wallets[symbol] = Decimal(data["walletBalance"]);
				self.info(f"Updated trading wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);
		if self.balanceCallback is not None:
			self.balanceCallback();
		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessageAccount(self, message): # MXC currently doesn't have balance updates via WS
		try:
			message = json.loads(message);
			
			if "topic" in message:
				if message["topic"] == "wallet":
					return self.onBalanceUpdate(message);
			
			if "op" in message:
				if message["op"] == "pong":
					return self.onPong(message);
				
				if message["op"] == "subscribe":
					return self.onNotification(message);
					
				if message["op"] == "auth":
					return self.onAuth(message);
					
			self.warning(f"Unexpected WS account message received; {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
