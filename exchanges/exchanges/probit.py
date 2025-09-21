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

class Probit(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="probit",
			url = "https://api.probit.com/api/exchange/v1/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
		self.order_fees = {};
		
		if self.key != "" and self.secret != "":
			try:
				auth = self._getAuthorization();
				self.auth_token = auth[0];
				self.auth_expiry = time.time() + auth[1] - 15;
				
				self.auth_keeper = Thread(target=self._authKeeper);
				self.auth_keeper.start();
				
				# self.updateWallet();
				self.order_fees = self.getFeeRate();
			except Exception as e:
				self.warning(f"Initial auth failed; exchange is running in public mode only; error: {str(e)}");
				self.warning(traceback.format_exc());
				
				self.auth_token = None;
				self.auth_expiry = 0;
	
	def _authKeeper(self):
		while self.running:
			time.sleep(1);
			
			if time.time() < self.auth_expiry:
				continue;
			
			try:
				auth = self._getAuthorization();
				self.auth_token = auth[0];
				self.auth_expiry = time.time() + auth[1] - 15;
			except Exception as e:
				self.warning(f"Re-authentication failed; error: {str(e)}");
				self.warning(traceback.format_exc());
			
				self.auth_expiry = time.time() + 60;
				self.auth_token = None;
				continue;
			
			self.info(f"Got new authorization token ({self.auth_token}), will expire on {self.auth_expiry}");
			self.startPrivateWS();
		
		self.auth_keeper = None;
	
	def _getAuthorization(self):
		if self.key == "" or self.secret == "":
			raise UnauthorizedError("No key and/or secret specified");
		
		payload = {"grant_type": "client_credentials"};
		url = "https://accounts.probit.com/token";
		credentials = f"{self.key}:{self.secret}";
		encoded = base64.b64encode(credentials.encode()).decode();
		
		headers = {
			"accept": "application/json",
			"content-type": "application/json",
			"Authorization": f"Basic {encoded}"
		};
		
		res = requests.post(url, json=payload, headers=headers).json();
		try:
			return res["access_token"], res["expires_in"];
		except:
			if "error" in res:
				raise Exception(res["error"]);
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://api.probit.com/api/exchange/v1/ws", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		if self.ws is None:
			self.startWS();
		
		self.info("Authenticating to private WS...");
		while self.ws and not self.ws.sock.connected: # wait for sock connection if ws actually exists
			time.sleep(0.25);
		
		if self.ws is None: # maybe WS was just shutting down
			return self.startPrivateWS();
		
		self.ws.send(json.dumps({"type":"authorization", "token":self.auth_token}));

	## API calls & signing
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		try:
			data = res.json();
			if res.status_code == 200:
				return data["data"];
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		try:
			data = res.json();
			if res.status_code == 200:
				return data["data"];
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def generateHeaders(self):
		return {
			"Content-Type":"application/json",
			"Authorization":f"Bearer {self.auth_token}"
		};
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if self.auth_token is None:
			raise UnauthorizedError("No auth token available");
		
		_type = _type.upper();
		if params is None: params = {};
		
		headers = self.generateHeaders();
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
			
		elif _type == "POST":
			res = requests.post(self.url+path, json=params, headers=headers);
			
		# elif _type == "DELETE":
			# res = requests.delete(self.url+path, params=params, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200:
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("currency");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["id"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("market");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["id"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("market");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		precision_amount = {};
		precision_price = {}
		
		for x in res:
			precision_amount[x["id"]] = Decimal(x["quantity_precision"]);
			precision_price[x["id"]] = Decimal(x["price_increment"]);
		
		return precision_amount, precision_price;
	
	def getTickers(self):
		raise NotImplementedError("getTickers() on 'Probit' does not provide ask nor bid")
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("balance");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		self.info("getWallets() result ", res);
		return {x["currency_id"]:Decimal(x["total"]) for x in res};
	
	def getFeeRate(self):
		self.info("getFeeRate() call");
		
		try:
			res = self.get("market");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["id"]:Decimal(x["taker_fee_rate"])/100 for x in res};
		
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
			order_type = "gtc";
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
		amount *= 1-self.order_fees.get(symbol, Decimal());
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"market_id":symbol,
			"type":"limit",
			"side":"buy" if amount > 0 else "sell",
			"time_in_force":order_type,
			"quantity":"{0:f}".format(round(abs(amount), 16)),
			"limit_price":"{0:f}".format(round(price, 16))
		};
		
		try:
			res = self.call("new_order", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self._traded = True;
		
		order_id = res["id"];
		while res["status"] == "open":
			time.sleep(0.25);
			res = self.getOrderInfo(symbol, order_id);
		
		return Decimal(res["filled_quantity"]);
	
	def getOrderInfo(self, _symbol, orderid):
		self.info(f"getOrderInfo({_symbol}, {orderid}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"market_id":symbol,
			"order_id":orderid
		};
		
		try:
			res = self.call("order", params=params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[0];
	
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
			
			self.ws.send(json.dumps({"type":"subscribe", "channel":"marketdata", "market_id":symbol, "filter":["order_books"], "interval":500}));
			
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
			self.ws.send(json.dumps({"type":"unsubscribe", "channel":"marketdata", "market_id":symbol}));
				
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
		symbol = message["market_id"];
		
		asks = {Decimal(x["price"]):Decimal(x["quantity"]) for x in message["order_books"] if x["side"] == "sell"};
		bids = {Decimal(x["price"]):Decimal(x["quantity"]) for x in message["order_books"] if x["side"] == "buy"};
	
		if "reset" in message and message["reset"]:
			self.setOrderBook(symbol, asks, bids, update_time=time.time()*1000);
		else:
			self.updateOrderBook(symbol, asks, bids, update_time=time.time()*1000);
	
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			_symbol = symbol;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onAuth(self, message):
		result = message.get("result", None);
		if result != "ok":
			self.error(f"Failed to authenticate to private WS; {message}");
			return;
		
		self.info("Successfully authenticated to private WS, subscribing to balance updates");
		self.ws.send(json.dumps({"type":"subscribe", "channel":"balance"}));
	
	def onBalanceUpdate(self, message):
		for symbol,data in message["data"].items():
			if data["total"] != "0":
				self.wallets[symbol] = Decimal(data["total"]);
			else:
				self.wallets.pop(symbol, None);
				continue;
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.info(f"Updated trading wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
		
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "type" in message:
				if message["type"] == "authorization":
					return self.onAuth(message);
			
			if "channel" in message:
				if message["channel"] == "balance":
					return self.onBalanceUpdate(message);
				
				if message["channel"] == "marketdata":
					return self.onOrderBook(message);

			self.warning(f"Unexpected WS message received; {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
