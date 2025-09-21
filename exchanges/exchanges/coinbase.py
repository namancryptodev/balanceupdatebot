import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;


from threading import Thread;
from decimal import Decimal;

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
import time
import secrets

from .base.exchange import Exchange;
from .base.exceptions import *;

class Coinbase(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name="coinbase",
			url = "https://api.coinbase.com/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);

		self.base_url = "api.coinbase.com/";
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._subscriptions = [];
		
		self._startOrderBookThreads();
	
	def WSSign(self, request):
		toSign = request["timestamp"] + request["channel"] + ",".join([x for x in request["product_ids"]]);
		return hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).hexdigest();
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		if len(self.key) == 0 or len(self.secret) == 0: # coinbase WS requires authorization with every request -.-
			raise UnauthorizedError("No key/secret specified");
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://advanced-trade-ws.coinbase.com", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError, header=[]);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;

		self.ws_account = websocket.WebSocketApp("wss://advanced-trade-ws-user.coinbase.com", on_open=self.onOpenAccount,
												 on_close=self.onCloseAccount, on_message=self.onMessageAccount,
												 on_error=self.onErrorAccount);

		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();

		return True;
	
	## API calls & signing
	def generateHeaders(self, _type, path, params):
		uri = f"{_type} {self.base_url}{path}"
		jwt_token = self.build_jwt(uri)

		headers = {
			"Authorization": f"Bearer {jwt_token}",
		};
		
		return headers;

	def build_jwt(self, uri=None):

		secretB64 = bytes(self.secret, encoding="utf8").decode(
			"unicode_escape"
		)
		private_key_bytes = secretB64.encode('utf-8')
		try:
			private_key = serialization.load_pem_private_key(private_key_bytes, password=None)
		except ValueError as e:
			print("Key loading failed:", e)
			raise

		jwt_payload = {
			'sub': self.key,
			'iss': "cdp",
			'nbf': int(time.time()),
			'exp': int(time.time()) + 120
		}

		if uri:
			jwt_payload["uri"] = uri

		jwt_token = jwt.encode(
			jwt_payload,
			private_key,
			algorithm='ES256',
			headers={'kid': self.key, 'nonce': secrets.token_hex()},
		)
		return jwt_token

	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if params is None: params = {};

		headers = self.generateHeaders(_type, path, params);
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
			
		elif _type == "POST":
			res = requests.post(self.url+path, data=json.dumps(params) if len(params) > 0 else None, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("v2/currencies/crypto");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["code"] for x in res["data"]];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.call("api/v3/brokerage/products");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["product_id"] for x in res["products"]];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.call("api/v3/brokerage/products");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		precision_amount = {};
		precision_price = {}
		
		for x in res["products"]:
			precision_amount[x["product_id"]] = Decimal(x["base_increment"]);
			precision_price[x["product_id"]] = Decimal(x["quote_increment"]);
		
		return precision_amount, precision_price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			# v3 / brokerage / accounts
			res = self.call("api/v3/brokerage/accounts", {"limit" :200});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["available_balance"]["currency"]:(Decimal(x["available_balance"]["value"])+Decimal(x["hold"]["value"])) for x in res["accounts"] if (Decimal(x["available_balance"]["value"])+Decimal(x["hold"]["value"])) > 0};
		
	# def getDepositAddress(self, _symbol):
		# self.info(f"getDepositAddress({_symbol}) call");.

	
	# def generateDepositAddress(self, _symbol):
		# self.info(f"getDepositAddress({_symbol}) call");
		
		# return self.getDepositAddress(_symbol);
	
	# def withdraw(self, _symbol, amount, address):
		# self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		# _symbol = _symbol.upper();
		
		# raise ManualWithdrawRequiredError(f"Withdraw function is not supported by AscendEx");
		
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
		
		# amount = Decimal(str(amount)).quantize(self.precision_amount[symbol]);
		# price = Decimal("{0:f}".format(price)).quantize(self.precision_price[symbol]);
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"client_order_id":str(int(time.time()*1000)),
			"product_id":symbol,
			"side":"BUY" if amount > 0 else "SELL",
			"order_configuration":{
				"limit_limit_gtc":{
					"base_size":"{0:f}".format(abs(amount)),
					"limit_price":"{0:f}".format(price)
				}
			}
		};
		
		start = time.time();
		try:
			res = self.call("api/v3/brokerage/orders", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if order_type == "FOK" or order_type == "IOC":
			if time.time() - start < 0.5:
				time.sleep(0.5+start-time.time());
				
			try:
				self.call("api/v3/brokerage/orders/batch_cancel", params={"order_ids":[res["order_id"]]}, _type="POST");
			except CallError as ce:
				self.error(f"\tcall fail: {str(ce)}");
				# raise;
		
		time.sleep(0.1);
		order_info = self.getOrderInfo(res["order_id"]);
		self.info(order_info);
		
		try: amount = Decimal(order_info["order"]["filled_size"]);
		except: amount = Decimal();
		
		self._traded = True;
		return amount;
	
	def getOrderInfo(self, order_id):
		self.info(f"getOrderInfo({order_id}) call");
		
		try:
			res = self.call(f"api/v3/brokerage/orders/historical/{order_id}");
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
			
			req = {"type":"subscribe", "timestamp":str(int(time.time())), "channel":"level2", "product_ids":[symbol]};
			req["signature"] = self.WSSign(req);
			req["api_key"] = self.key;
			
			self.ws.send(json.dumps(req));
			
		elif type == "ticker":
			raise Exception("Tickers are not implemented for Coinbase right now")
			# self.subscribed.append([_symbol, "ticker"]);
			# self.ws.send(json.dumps({"type":"subscribe", "channels":["ticker"], "product_ids":[symbol]}));
			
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
		
		self.info(f"\tunsubscribing from {subscribe_data}");
		
		if type == "orderbook":
			req = {"type":"unsubscribe", "timestamp":str(int(time.time())), "channel":"level2", "product_ids":[symbol]};
			req["signature"] = self.WSSign(req);
			req["api_key"] = self.key;
			
			self.ws.send(json.dumps(req));
		else:
			raise Exception("Tickers are not implemented for Coinbase right now")
			# self.ws.send(json.dumps({"type":"unsubscribe", "channels":["ticker"], "product_ids":[symbol]}));
		
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onSubNotification(self, events):
		new = [];
		removed = [];
		for event in events:
			for s in event["subscriptions"]["level2"]:
				if s not in self._subscriptions:
					new.append(self.getGeneralSymbol(s) or s);
					self._subscriptions.append(s);
		
		for s in self._subscriptions:
			if s not in event["subscriptions"]["level2"]:
				removed.append(self.getGeneralSymbol(s) or s);
				try: self._subscriptions.remove(s);
				except: pass;
		
		if len(new) > 0:
			self.info(f"successfully subscribed to: {new}");
		if len(removed) > 0:
			self.info(f"successfully unsubscribed from: {removed}");
	
	def onOrderBook(self, events):
		for event in events:
			symbol = event["product_id"];
			token,quote = symbol.split("-");
			if quote == "USD":
				quote = "USDC";
			symbol = f"{token}-{quote}";
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle orderbook event");
				continue;
		
			if [_symbol, "orderbook"] not in self.subscribed:
				self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
				
				if symbol in self.order_book:
					self.removeOrderBook(symbol);
					self.info(f"\tremoved {symbol} from orderbook");
				
				return;
		
			if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
				self.info(f"onOrderBook() callback for {_symbol}");
				self.last_ob_update[symbol] = time.time();
			
			bid_updates = {};
			ask_updates = {};
			
			for update in event["updates"]:
				if update["side"] == "bid":
					bid_updates[Decimal(update["price_level"])] = Decimal(update["new_quantity"]);
				else:
					ask_updates[Decimal(update["price_level"])] = Decimal(update["new_quantity"]);
			
			if event["type"] == "snapshot":
				self.setOrderBook(symbol, ask_updates, bid_updates);
			else:
				self.updateOrderBook(symbol, ask_updates, bid_updates);

	def onMessageAccount(self, message):
		try:
			message = json.loads(message);

			if "events" not in message:
				return;

			if message["channel"] == "heartbeats" and "subscriptions" in message["events"][0] and message["events"][0]["subscriptions"] == "heartbeats":
				self.info("received private heartbeat");
				return;

			if message["channel"] != "heartbeats":
				self.info(f"message: {message}");

			if "type" in message["events"][0] and message["events"][0]["type"] == "update":
				self.info(f"message: {message}");
				self.updateWallet();
				return;

		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");

		## WEBSOCKET CALLBACKS
	def onOpenAccount(self):
		Exchange.onOpenAccount(self);

		print("WebSocket connection opened.")
		# Authenticate WebSocket connection
		jwt_token = self.build_jwt()
		subscribe_message = {
			"type": "subscribe",
			"channel": "user",
			"jwt": jwt_token
		}
		self.ws_account.send(json.dumps(subscribe_message))

		heartbeat_subscribe_message = {
			"type": "subscribe",
			"channel": "heartbeats",
			"jwt": jwt_token
		}

		self.ws_account.send(json.dumps(heartbeat_subscribe_message))


	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "channel" in message:
				if message["channel"] == "subscriptions":
					return self.onSubNotification(message["events"]);
				elif message["channel"] == "l2_data":
					return self.onOrderBook(message["events"]);
			
			self.info("unexpected message received:", message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");