import time, json, traceback;
import requests, websocket;
import hashlib, hmac;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Gate(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="gate",
			url = "https://api.gateio.ws/api/v4/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.last_id = 10;
		self.ws_ping_thread = None;
		
		self._startOrderBookThreads();
		
		# if (self.key is not None and self.key != "") and (self.secret is not None and self.secret != ""):
			# try:
				# self.updateWallet();
			# except Exception as e:
				# self.info(f"failed to update wallets with current key/secret pair; {str(e)}");
	
	def _pingFun(self, interval):
		last = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time() - last < interval:
				continue;
			
			last = time.time();
			
			if self.ws is None:
				continue;
			
			try:
				self.ws.send(json.dumps({"time":int(time.time()), "channel":"spot.ping"}));
			except:
				self.error(f"while sending ping");
			
		self.ws_ping_thread = None;
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://api.gateio.ws/ws/v4/", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		if self.ws_ping_thread is None:
			self.ws_ping_thread = Thread(target=self._pingFun, args=(30,));
			self.ws_ping_thread.start();
		
		return True;
	
	def startPrivateWS(self):
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.startWS();
	
	
	# def auth(self, key=None, secret=None, use_ws=False):
		# self.key = key if key is not None else self.key;
		# self.secret = secret if secret is not None else self.secret;
	
		# self.updateWallets();
		# self.info("Wallet updated:", self.wallets);
		
		# self.withdrawal_fees = self.getWithdrawalFees();
		# self.authWS();
	
	
	## API calls & signing
	def sign(self, method, url, query_string="", payload_string=""):
		timestamp = str(time.time());
		m = hashlib.sha512();
		m.update(payload_string.encode("utf-8"));
		hashed_payload = m.hexdigest();
		
		toSign = f"{method}\n{url}\n{query_string}\n{hashed_payload}\n{timestamp}";
		signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha512).hexdigest();
		
		return {"KEY":self.key, "Timestamp":timestamp, "SIGN":signed};
	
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
		
		query = urllib.parse.urlencode(params) if type in ["GET", "DELETE"] else "";
		payload = json.dumps(params) if type == "POST" else "";
		
		sign = self.sign(type, "/api/v4/"+path, query, payload);
		headers = {"Accept": "application/json", "Content-Type": "application/json"};
		headers.update(sign);
		
		if type == "GET":
			res = requests.get(self.url+path, params=query, headers=headers);
		elif type == "POST":
			res = requests.post(self.url+path, data=payload, headers=headers);
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200 or res.status_code == 201 or res.status_code == 202:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("spot/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["currency"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("spot/currency_pairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["id"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("spot/currency_pairs");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = {};
		price = {};
		for data in res:
			if "amount_precision" not in data or "precision" not in data: continue;
			
			amount[data["id"]] = Decimal(data["amount_precision"]);
			price[data["id"]] = Decimal(data["precision"]);
		
		return amount, price;
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("spot/tickers");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["currency_pair"].replace("_", ""): {
				"last":Decimal(x["last"]),
				"ask":Decimal(x["lowest_ask"] or 0),
				"bid":Decimal(x["highest_bid"] or 0),
				"volume":Decimal(x["quote_volume"])
			}
			for x in res};
	
	def getWithdrawalFees(self):
		self.info("getWithdrawalFees() call");
		
		try:
			res = self.call("wallet/withdraw_status", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"].upper():Decimal(x["withdraw_fix"]) for x in res if Decimal(x["withdraw_fix"]) > 0.0};
	
	def getWallets(self):
		self.info("getWallets() call");
	
		try:
			res = self.call("spot/accounts", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"]:(round(Decimal(x["available"]), 8)+round(Decimal(x["locked"]), 8)) for x in res if (Decimal(x["available"])+Decimal(x["locked"])) > 0.0};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
	
		try:
			res = self.call("wallet/deposit_address", {"currency":symbol}, type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if " " in res["address"]: # most likely not an address, but a message about new address being generated
			self.info(f"\tgeneration of deposit address for {symbol} has been requested");
			raise DepositAddressRequestedError(f"generation of deposit address for {symbol} has been requested");
		
		if "multichain_addresses" in res:
			for chain in res["multichain_addresses"]:
				if chain["chain"] == "ETH":
					return chain["address"];
		
		return res["address"];
	
	def generateDepositAddress(self, symbol):
		self.info(f"generateDepositAddress({symbol}) call");
		
		return self.getDepositAddress(symbol);
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"currency":symbol,
			"address":address,
			"amount":str(amount),
			"memo":"",
			"chain":"ETH"
		};
		
		try:
			res = self.call("withdrawals", params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.withdrawal_fees = self.getWithdrawalFees();
		try: fee = self.withdrawal_fees[symbol];
		except: fee = Decimal();
		
		return "id" in res and len(res["id"]) > 0, round(amount-fee, 8);
		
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
		
		amount = Decimal(str(amount));
		params = {
			"currency_pair":symbol,
			"account":"spot",
			"side":"buy" if amount > 0 else "sell",
			"amount":"{0:f}".format(abs(amount)),
			"price":"{0:f}".format(price),
			"time_in_force":order_type
		};
		
		try:
			res = self.call("spot/orders", params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = abs(Decimal(res["amount"])) - Decimal(res["left"]);
		if "fee" in res and "fee_currency" in res and res["fee_currency"] == token:
			amount -= abs(Decimal(res["fee"]));
		
		# return round(amount-Decimal("0.000000005"), 8);
		return amount;
	
	def orderCancel(self, _symbol, order_id):
		self.info(f"orderCancel({_symbol}, {order_id}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		try:
			res = self.call(f"spot/orders/{order_id}", params={"currency_pair":symbol}, type="DELETE");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getOpenOrders(self):
		self.info(f"getOpenOrders() call");
		
		try:
			res = self.call(f"spot/open_orders");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		standard_orders_info = [{
			"symbol":x["currency_pair"],
			"orders":[{
				"id":y["id"],
				"create_time":y["create_time_ms"],
				"update_time":y["update_time_ms"],
				"type":y["type"],
				"status":y["status"],
				"account":y["account"],
				"side":y["side"].lower(),
				"amount":y["amount"],
				"price":y["price"],
				"time_in_force":y["time_in_force"],
				"iceberg":y["iceberg"],
				"remaining":y["left"],
				"filled_quote":y["filled_total"]
			} for y in x["orders"] ]
		} for x in res ];
		
		self.info(res);
		
		return standard_orders_info;
	
	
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
			
			time.sleep(2);
			return self.subscribe(_symbol, type, i=i+1);
		
		type = type.lower();
		if [_symbol, type] in self.subscribed:
			self.info(f"\texchange is already subscribed to {_symbol} as {type}; skipping...");
			return;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
		
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"channel":"spot.order_book", "time":int(time.time()), "event":"subscribe", "payload":[symbol, "20", "1000ms"]}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"channel":"spot.tickers", "time":int(time.time()), "event":"subscribe", "payload":[symbol]}));
		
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
		
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
			
		self.info(f"\tunsubscribing from symbol: {_symbol}");
		if type == "orderbook":
			self.ws.send(json.dumps({"channel":"spot.order_book", "time":int(time.time()), "event":"unsubscribe", "payload":[symbol, "20", "1000ms"]}));
		
		elif type == "ticker":
			self.ws.send(json.dumps({"channel":"spot.tickers", "time":int(time.time()), "event":"subscribe", "payload":[symbol]}));
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		Exchange.onOpen(self);
		
		if self.key == "" or self.secret == "":
			return;
		
		# sign to balance updates
		timestamp = int(time.time());
		to_sign = f"channel=spot.balances&event=subscribe&time={timestamp}";
		sign = hmac.new(self.secret.encode(), to_sign.encode(), hashlib.sha512).hexdigest();
		
		request = {
			"time":timestamp,
			"channel":"spot.balances",
			"event":"subscribe",
			"auth": {
				"method":"api_key",
				"KEY":self.key,
				"SIGN":sign
			}
		};
		
		self.ws.send(json.dumps(request));
	
	def onNotification(self, message):
		if message["event"] == "subscribe":
			if message["channel"] == "spot.balances":
				if message["result"]["status"] == "success":
					self.info(f"[NOTIFY] successfully subscribed to balance updates");
					self.updateWallet();
				else:
					self.info(f"[NOTIFY] failed to subscribe to balance updates; {message}");
	
	def onTicker(self, message):
		data = message["result"];
		symbol = data["currency_pair"];
		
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
		
		self.ticker[symbol] = {"bid":Decimal(data["highest_bid"]), "ask":Decimal(data["lowest_ask"])};
	
	def onOrderBook(self, message):
		data = message["result"];
		symbol = data["s"];
		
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
	
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in data["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in data["bids"]};
		
		self.setOrderBook(symbol, asks, bids, update_time=data["t"]);
	
	def onBalanceUpdate(self, message):
		data = message["result"];
		
		for update in data:
			symbol = update["currency"];
		
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.wallets[symbol] = round(Decimal(update["available"]), 8);
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
			
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "event" not in message:
				return self.error(f"missing 'event' in message; {message}");
			
			if "subscribe" in message["event"]:
				return self.onNotification(message);
			
			if message["event"] == "update":
				if message["channel"] == "spot.tickers":
					return self.onTicker(message);
				
				if message["channel"] == "spot.order_book":
					return self.onOrderBook(message);
			
				if message["channel"] == "spot.balances":
					# try:
					# 	self.updateWallet();
					# except Exception as e:
					# 	self.error(f"failed to update wallets, will try again; {str(e)}");
					return self.onBalanceUpdate(message);
			
			if "pong" not in message["channel"]:
				self.info(message);
			
			return;
			
			if "error" in message and message["error"] is not None:
				self.info(message);
				self.info("[SUBSCRIPTION ERROR]", message["error"]);
				return;
			
			if "method" not in message:
				if "result" in message: # notification about successful subscription
					if message["result"]["status"] == "success":
						self.info("[SUBSCRIPTION SUCCESS]", message["id"]);
						
						if message["id"] == 0: # signed successfully, subscribe to balance updates
							self.ws.send(json.dumps({"id":1, "method":"balance.subscribe", "params":[]}));
					else:
						self.warning("unexpected notification", message);
						
					return;
				
				else:
					self.warning("unexpected notification", message);
					return;
				
				self.info("[UNKNOWN MESSAGE]", message);
				return;
			
			if message["method"] == "ticker.update":
				return self.onTicker(message);
			
			if message["method"] == "depth.update":
				return self.onOrderBook(message);
			
			if message["method"] == "balance.update":
				return self.onBalanceUpdate(message);
			
			self.info(f"[INFO] unexpected/unknown message: {message}");
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");