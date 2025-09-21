import time, json, traceback;
import requests, websocket;
import hashlib, hmac;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Crypto(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name="crypto",
			url = "https://api.crypto.com/exchange/v1/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return False;
	
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://stream.crypto.com/exchange/v1/market", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		return True;
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return False;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account = websocket.WebSocketApp("wss://stream.crypto.com/exchange/v1/user", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		return True;
	
	
	## API calls & signing
	# def generateHeaders(self, path, body):
		# nonce = str(int(time.time()*1000));
		# toSign = f"/api/{path}{nonce}{json.dumps(body)}";
		# signature = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha384).hexdigest();
		
		# return {"bfx-nonce":str(nonce), "bfx-apikey":self.key, "bfx-signature":signature, "content-type":"application/json"};
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json()["result"];
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def sign(self, params, path, timestamp, id):
		params = sorted(params.items(), key=lambda x: x[0]);
		param_str = "".join(["".join(x) for x in params]);
		sign_str = f"{path}{str(id)}{self.key}{param_str}{str(timestamp)}";
		return hmac.new(self.secret.encode("utf-8"), sign_str.encode("utf-8"), hashlib.sha256).hexdigest();
	
	def call(self, path, params=None, method="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		timestamp = int(time.time()*1000);
		
		req = {
			"id":timestamp,
			"method":path,
			"api_key":self.key,
			"params":{},
			"nonce":timestamp
		};
		
		if len(params) > 0:
			req["params"] = params;
		
		req["sig"] = self.sign(params, path, timestamp, req["id"]);
		
		if method == "GET":
			res = requests.get(self.url+path, params=req);
		elif method == "POST":
			res = requests.post(self.url+path, data=json.dumps(req), headers={"Content-Type":"application/json"});
		
		if res.status_code == 200:
			return res.json()["result"];
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("public/get-instruments");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		base = set();
		quote = set();
		for data in res["data"]:
			if "-" in data["symbol"]:
				continue;
			
			try: _b,_q = data["symbol"].split("_");
			except:
				# print(data["symbol"]);
				continue;
			
			base.add(_b);
			quote.add(_q);
		
		return list(base | quote);
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("public/get-instruments");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res["data"] if "-" not in x["symbol"]];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("public/get-tickers");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["i"]: {
				"last":Decimal(str(x["a"])),
				"ask":Decimal(str(x["k"] or 0)),
				"bid":Decimal(str(x["b"] or 0)),
				"volume":Decimal(str(x["vv"]))
			}
		for x in res["data"]};
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("public/get-instruments");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = {};
		price = {};
		for data in res["data"]:
			if "-" in data["symbol"]:
				continue
			
			amount[data["symbol"]] = Decimal(data["quantity_decimals"]);
			price[data["symbol"]] = Decimal(data["quote_decimals"]);
		
		return amount, price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("private/user-balance", method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		wallets = {};
		for data in res["data"]:
			for balance in data["position_balances"]:
				wallets[balance["instrument_name"]] = Decimal(balance["quantity"]);
		
		return wallets;
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("private/get-deposit-address", params={"currency":symbol.upper()}, method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res["deposit_address_list"]:
			if address["network"] == "ETH":
				return address["address"];
		
		return None;
	
	def generateDepositAddress(self, symbol):
		self.info(f"generateDepositAddress({symbol}) call");
		
		return self.getDepositAddress(symbol);
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		raise NotImplementedError("withdraw() not implemented for crypto.com");
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "GOOD_TILL_CANCEL";
		elif type == "fok":
			order_type = "FILL_OR_KILL";
		elif type == "ioc":
			order_type = "IMMEDIATE_OR_CANCEL";
		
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
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		amount = Decimal(str(amount));
		params = {
			"instrument_name":symbol,
			"side":"BUY" if amount > 0 else "SELL",
			"type":"LIMIT",
			"price":"{0:f}".format(price),
			"quantity":str(abs(amount)),
			"time_in_force":order_type
		};
		
		try:
			res = self.call("private/create-order", params=params, method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		orderid = res["order_id"];
		order_info = None;
		start = time.time();
		
		while order_info is None and time.time() - start < 5:
			time.sleep(0.2);
			order_info = self.getOrderInfo(orderid);
			if order_info["status"] == "ACTIVE":
				order_info = None;
		
		try:
			return Decimal(order_info["cumulative_quantity"]);
		except:
			return Decimal();
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		try:
			res = self.call("private/get-order-detail", params={"order_id":orderid}, method="POST");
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
			
			timestamp = int(time.time()*1000);
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"id":timestamp, "nonce":timestamp, "method":"subscribe", "params":{"channels":[f"book.{symbol}"]}}));
			
		elif type == "ticker":
			pass;
			# self.subscribed.append([_symbol, "ticker"]);
			# self.ws.send(json.dumps({"event":"subscribe", "channel":"ticker", "symbol":symbol}));
			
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
		timestamp = int(time.time()*1000);
		self.ws.send(json.dumps({"id":timestamp, "nonce":timestamp, "method":"unsubscribe", "params":{"channels":[f"book.{symbol}.50"]}}));
		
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
		
		timestamp = int(time.time()*1000);
		params = {
			"id": timestamp,
			"method": "public/auth",
			"api_key": self.key,
			"sig": self.sign({}, "public/auth", timestamp, timestamp),
			"nonce": timestamp
		}
		
		self.ws_account.send(json.dumps(params));
	
	def onNotification(self, message):
		if message["method"] == "subscribe":
			symbol = message["channel"].split(".")[1];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle subscription");
				return;
			
			return self.info(f"handling subscription - {_symbol}");
		
		self.warning(f"unhandled notification; {message}");
	
	def onOrderBook(self, message):
		symbol = message["instrument_name"];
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
	
		data = message["data"][0];
		asks = {Decimal(x[0]):Decimal(x[1]) for x in data["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in data["bids"]};
		
		self.setOrderBook(symbol, asks, bids);
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "method" in message:
				if message["method"] == "public/heartbeat":
					return self.ws.send(json.dumps({"id":message["id"], "method":"public/respond-heartbeat"}));
				
				if message["method"] == "subscribe":
					if "result" in message:
						return self.onOrderBook(message["result"]);
					else:
						return self.onNotification(message);
				
				if message["method"] == "unsubscribe":
					return; # no field value for symbol, we don't know what we just unsubbed (need to pair with request IDs)
			
			self.warning(f"unexpected/unhandled WS message; {message}");
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, message):
		wallet_new = {};
		for data in message["data"]:
			for balance in data["position_balances"]:
				wallet_new[balance["instrument_name"]] = Decimal(balance["quantity"]);
		
		if self.wallets == wallet_new:
			return;
		
		self.wallets = wallet_new;
		self.info(f"Updated wallet, new wallet: {self.wallets}");
		
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if "method" in message:
				if message["method"] == "public/heartbeat":
					return self.ws_account.send(json.dumps({"id":message["id"], "method":"public/respond-heartbeat"}));
				
				if message["method"] == "public/auth":
					if message["code"] == 0:
						self.info("successfully authenticated to private WS, subscribing to balance updates...");
						timestamp = int(time.time()*1000);
						self.ws_account.send(json.dumps({"id":timestamp, "method":"subscribe", "params":{"channels":["user.balance"]}}));
					else:
						self.warning(f"failed to authenticate to private WS; {message}");
					
					return;
				
				if message["method"] == "subscribe":
					if "result" in message:
						if "balance" in message["result"]["subscription"]:
							return self.onBalanceUpdate(message["result"]);
					else:
						return;
			
			self.warning(f"unexpected/unhandled WS account message; {message}");
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");