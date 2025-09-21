import time, json, traceback;
import requests, websocket;
import hashlib, hmac, gzip;
import urllib.parse;
import base64;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Cexio(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name="cexio",
			url = "https://trade.cex.io/api/spot/rest-public",
			url_auth = "https://trade.cex.io/api/spot/rest",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger = logger
		);
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
		
	def _pingFun(self, ws):
		last_ping = time.time();
		while self.running:
			time.sleep(0.5);
			
			if time.time()-last_ping < 5:
				continue;
			
			try:
				ws.send(json.dumps({"e":"ping"}));
				last_ping = time.time();
			except:
				last_ping += 2 # send again in 2 sec
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://trade.cex.io/api/spot/ws-public", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	# def startPrivateWS(self): # private WS not used, account/wallet updates don't allow for proper balance tracking
		# if self.key == "" or self.secret == "":
			# self.error(f"Could not start private WebSocket connection without key/secret");
			# return False;
		
		# if self.ws_account is not None:
			# return False;
		
		# self.info("Starting account WS...");
		# self.ws_account = websocket.WebSocketApp("wss://trade.cex.io/api/spot/ws", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		# self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		# self.ws_account_thread.start();
		
		# ping_thread = Thread(target=self._pingFun, args=(self.ws_account,));
		# ping_thread.daemon = True;
		# ping_thread.start();
		
		# return True;
	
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
	def get(self, path, params=None):
		if params is None: params = {};
		
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def sign(self, path, params, timestamp):
		to_sign = f"{path[1:]}{timestamp}{json.dumps(params)}";
		signed = hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).digest();
		return base64.b64encode(signed).decode("utf-8");
	
	def generateHeaders(self, path, params, timestamp):
		return {
			"Content-Type":"application/json",
			"X-AGGR-KEY":self.key,
			"X-AGGR-TIMESTAMP":str(timestamp),
			"X-AGGR-SIGNATURE":self.sign(path, params, timestamp)
		};
	
	def call(self, path, params=None, method="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		timestamp = int(time.time());
		headers = self.generateHeaders(path, params, timestamp);
		
		if method == "GET":
			res = requests.get(self.url_auth+path, params=params, headers=headers);
		elif method == "POST":
			res = requests.post(self.url_auth+path, json=params, headers=headers);
		
		if res.status_code == 200:
			return res.json();
		
		try: raise ERROR_MAPPING[res.status_code](res.json());
		except: raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("/get_currencies_info");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["currency"] for x in res["data"]];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("/get_pairs_info");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["base"]+"-"+x["quote"] for x in res["data"]];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		raise NotImplementedError("getTickers() not implemented for Cex.IO");
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("/get_pairs_info");
		except Exception as e:
			self.error(f"\tcall fail: {str(e)}");
			raise;
		
		precision_amount = {};
		precision_price = {};
		
		for pair in res["data"]:
			symbol = pair["base"]+"-"+pair["quote"];
			precision_price[symbol] = Decimal(str(pair["quotePrecision"]));
			precision_amount[symbol] = Decimal(str(pair["basePrecision"]));
		
		return precision_amount, precision_price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("/get_my_wallet_balance", method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;

		try:
			hold_bal_res = self.call("/get_my_account_status_v3", method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;

		balances = hold_bal_res["data"]["balancesPerAccounts"][""]

		hold_balances = {currency: Decimal(data["balanceOnHold"]) for currency, data in balances.items()}

		available_balance = {symbol:Decimal(data["balance"]) for symbol,data in res.get("data", {}).items() if Decimal(data["balance"]) > 0};

		merged_balance = {}

		for key in set(hold_balances.keys()).union(available_balance.keys()):
			merged_balance[key] = hold_balances.get(key, Decimal(0)) + available_balance.get(key, Decimal(0))

		return merged_balance;

	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		raise NotImplementedError("getDepositAddress not implemented for Coinex - requires chain");
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		raise NotImplementedError("generateDepositAddress not implemented for Coinex");
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		raise NotImplementedError("withdraw not implemented for Coinex - requires chain");
	
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		
		price = Decimal(str(price));
		amount = Decimal(str(amount));
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "GTC";
		elif type == "fok":
			order_type = "IOC";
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
		
		base,quote = symbol.split("-");
		timestamp = int(time.time()*1000);
		params = {
			"currency1":base,
			"currency2":quote,
			"side":"BUY" if amount > 0 else "SELL",
			"orderType":"Limit",
			"clientOrderId":str(timestamp),
			"timestamp":timestamp,
			"timeInForce":order_type,
			"amountCcy1":"{0:f}".format(abs(amount)),
			"price":"{0:f}".format(price)
		};
		
		try:
			res = self.call("/do_my_new_order", params=params, method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.info(res);
		
		order_id = res["data"]["orderId"];
		if order_id == "NONE":
			self.error(f"order failed; {res}");
			raise CallError(res);
		
		order_info = self.getOrderInfo(order_id);
		start = time.time();
		
		while not order_info["statusIsFinal"] and time.time() - start < 5:
			time.sleep(0.25);
			order_info = self.getOrderInfo(order_id);
		
		self.info(order_info);
		
		self._traded = True;
		try: return Decimal(order_info["executedAmountCcy1"]) if order_info["feeCurrency"] == quote else Decimal(order_info["executedAmountCcy1"])-Decimal(order_info["feeAmount"]);
		except: return Decimal();
	
	def getOrderInfo(self, order_id):
		self.info(f"getOrderInfo({order_id}) call");
		
		params = {
			"e":"get_my_orders",
			"oid":f"{int(time.time()*1000)}",
			"data":{},
			"orderId":int(order_id)
		};
		
		try:
			res = self.call("/get_my_orders", params=params, method="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["data"][0];
		
	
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
			self.ws.send(json.dumps({"e":"order_book_subscribe", "oid":int(time.time()*1000), "data":{"pair": symbol}}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			# self.ws.send(json.dumps({"command":"subscribe", "channel":channel}));
		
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
		
		if type == "orderbook":
			self.ws.send(json.dumps({"e": "order_book_unsubscribe", "oid":int(time.time()*1000), "data": {"pair": symbol}}));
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
	def onOrderBook(self, message):
		data = message["data"];
		if "error" in data:
			return self.error(f"OB subscription error: {data['error']}");
		
		symbol = data["pair"];
		snapshot = message["e"] == "order_book_subscribe";
		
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
		
		asks = {Decimal(price):Decimal(amount) for price,amount in data["asks"]};
		bids = {Decimal(price):Decimal(amount) for price,amount in data["bids"]};
		
		if snapshot:
			self.setOrderBook(symbol, asks, bids);
		else:
			self.updateOrderBook(symbol, asks, bids);
			
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onBalanceUpdate(self, message):
		data = message["data"]["balance_list"];
		for update in data:
			symbol = update["ccy"];
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.wallets[symbol] = Decimal(update["available"]);
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets);
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "e" in message:
				if message["e"] in ["connected", "pong"]:
					return;
				
				if message["e"] in ["order_book_subscribe", "order_book_increment"]:
					return self.onOrderBook(message);
				
				if message["e"] == "order_book_unsubscribe":
					return self.info(f"handling orderbook unsubscription - {message['data']['pair']}");
			
			self.warning(f"unknown/unexpected message: {message}");
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if "e" in message:
				if message["e"] == "pong":
					return;
				
				if message["e"] == "connected":
					self.info("connected to private WS, authenticating...");
					
					timestamp = int(time.time());
					to_sign = f"{timestamp}{self.key}";
					signature = hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).hexdigest().lower();
					return self.ws_account.send(json.dumps({"e":"auth", "auth":{"key":self.key, "timestamp":timestamp, "signature":signature}}));
				
				if message["e"] == "auth":
					if "ok" in message:
						self.info("successfully authenticated to private WS...");
						self.updateWallet();
						return;
					else:
						return self.error(f"failed to authenticate to private WS; {message}");
			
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