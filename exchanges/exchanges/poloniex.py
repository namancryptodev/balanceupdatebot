import time, json, traceback;
import requests, websocket;
import hashlib, hmac;
import urllib.parse;
import base64;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

# TODO: tickers are NOT done for new websocket version

class Poloniex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="poloniex",
   			url = "https://api.poloniex.com",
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
			time.sleep(1);
			
			if time.time()-last_ping < 20:
				continue;
			
			try:
				ws.send(json.dumps({"event":"ping"}));
				last_ping = time.time();
			except:
				last_ping += 3 # send again in 3 sec
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws.poloniex.com/ws/public", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	def startPrivateWS(self):
		if self.wallet_update_thread is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account = websocket.WebSocketApp("wss://ws.poloniex.com/ws/private", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws_account,));
		ping_thread.daemon = True;
		ping_thread.start();
		
		self.updateWallet();
	
	## API calls & signing
	def generateHeaders(self, rawParams):
		signature = hmac.new(self.secret.encode("utf-8"), rawParams.encode("utf-8"), hashlib.sha512).hexdigest();
		
		return {"Key":self.key, "Sign":signature};
	
	def get(self, path, params=None):
		if params is None: params = {};
		
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def sign(self, _type, path, params, timestamp):
		_type = _type.upper();
		to_sign = f"{_type}\n{path}\n";
		
		if _type == "GET":
			params["signTimestamp"] = timestamp;
			sorted_params = sorted(params.items(), key=lambda x: x[0], reverse=False);
			encoded_params = urllib.parse.urlencode(sorted_params);
			del params["signTimestamp"];
		else:
			requestBody = json.dumps(params);
			encoded_params = f"requestBody={requestBody}&signTimestamp={timestamp}";
		
		to_sign += encoded_params;
		signature = hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).digest();
		return base64.b64encode(signature).decode();
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		timestamp = int(time.time()*1000);
		signature = self.sign(_type, path, params, timestamp);
		headers = {
			"Content-Type":"application/json",
			"signatureMethod":"HmacSHA256",
			"signatureVersion": "2",
			"key":self.key,
			"signTimestamp":str(timestamp),
			"signature":signature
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
			return res.json();
		
		try: raise ERROR_MAPPING[res.status_code](res.json());
		except: raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = [];
		for x in res:
			for y in x:
				currencies.append(y);
		
		return currencies;
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("/markets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("/markets/ticker24h");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"].replace("_", ""): {
				"last":Decimal(x["markPrice"] or 0),
				"ask":Decimal(x["ask"]),
				"bid":Decimal(x["bid"]),
				"volume":Decimal(x["amount"])
			}
		for x in res};
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("/markets");
		except Exception as e:
			self.error(f"\tcall fail: {str(e)}");
			raise;
		
		precision_amount = {};
		precision_price = {};
		
		for data in res:
			symbol = data["symbolTradeLimit"]["symbol"];
			
			precision_amount[symbol] = Decimal(data["symbolTradeLimit"]["quantityScale"]);
			precision_price[symbol] = Decimal(data["symbolTradeLimit"]["priceScale"]);
		
		return precision_amount, precision_price;
		
	def getWithdrawalFees(self):
		self.info("getWithdrawalFees() call");
		
		try:
			res = self.get("/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		fees = {};
		for x in res:
			for symbol,data in x.items():
				fees[symbol] = Decimal(data["withdrawalFee"]);
		
		return fees;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("/accounts/balances", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for account in res:
			if account["accountType"] != "SPOT":
				continue;
			
			return {x["currency"]:(Decimal(x["available"])+Decimal(x["hold"])) for x in account["balances"]};
			break;
		
		return {};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		symbol = symbol.upper();
		
		try:
			res = self.call("/wallets/addresses", params={"currency":symbol}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[symbol] if symbol in res else self.generateDepositAddress(_symbol);
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		symbol = symbol.upper();
		
		try:
			res = self.call("/wallets/address", params={"currency":symbol}, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		if symbol == "USDT":
			symbol = "USDTETH";
		
		params = {
			"currency":symbol,
			"amount":str(amount),
			"address":address
		};
		
		try:
			res = self.call("/wallets/withdraw", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.withdrawal_fees = self.getWithdrawalFees();
		try: fee = self.withdrawal_fees[symbol];
		except: fee = Decimal("0");
		
		return "withdrawalRequestsId" in res and res["withdrawalRequestsId"] is not None and res["withdrawalRequestsId"] > 0, amount-fee;
	
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		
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
		
		if symbol not in self.precision_amount:
			self.error(f"\tcall fail: no quantity precision for {_symbol}");
			raise RuntimeError(f"no quantity precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.error(f"\tcall fail: no price precision for {_symbol}");
			raise RuntimeError(f"no price precision for {_symbol}");
		
		# price = round(price, self.precision_price[symbol]);
		# amount = round(amount, self.precision_amount[symbol]);
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"symbol":symbol,
			"side":"BUY" if amount > 0 else "SELL",
			"timeInForce":order_type,
			"type":"LIMIT",
			"price":"{0:f}".format(price),
			"quantity":"{0:f}".format(abs(amount)),
			"stpMode":"EXPIRE_TAKER"
		};
		
		try:
			res = self.call("/orders", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		order_id = res["id"];
		
		order_info = None;
		start = time.time();
		while order_info is None and time.time()-start < 5:
			time.sleep(0.35);
			try:
				order_info = self.getOrderInfo(order_id);
				if "state" not in order_info or order_info["state"] in ["NEW", "PARTIALLY_FILLED", "PENDING_CANCEL"]:
					order_info = None;
			except:
				order_info = None;
		
		try: return Decimal(order_info["filledQuantity"]);
		except: return Decimal();
	
	def getOrderInfo(self, order_id):
		self.info(f"getOrderInfo({order_id}) call");
		
		try:
			res = self.call(f"/orders/{order_id}");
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
			self.ws.send(json.dumps({"event":"subscribe", "channel":["book"], "symbols":[symbol], "depth":20}));
			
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
		self.ws.send(json.dumps({"event":"unsubscribe", "channel":["book"], "symbols":[symbol]}));
		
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
		signature = self.sign("GET", "/ws", {}, timestamp);
		
		params = {
			"key":self.key,
			"signTimestamp":timestamp,
			"signatureMethod":"HmacSHA256",
			"signatureVersion":"2",
			"signature":signature
		};
		
		req = {
			"event":"subscribe",
			"channel":["auth"],
			"params":params
		};
		
		self.ws_account.send(json.dumps(req));
	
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
		subscribed = message["event"] == "subscribe";
		symbol = message["symbols"][0];
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None: _symbol = symbol;
		
		if subscribed:
			self.info(f"handling subscription - {_symbol}");
		else:
			self.info(f"handling unsubscription - {_symbol}");
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "event" in message:
				if message["event"] == "pong":
					return;
				
				return self.onNotification(message);
			
			if message["channel"] == "book":
				return self.onOrderBook(message);
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if "event" in message:
				if message["event"] == "pong":
					return;
				
				if message["event"] == "subscribe":
					self.info(f"Successfully subscribed to authenticated channel '{message['channel']}'");
					return;
			
			if "channel" in message:
				if message["channel"] == "auth":
					if message["data"]["success"]:
						self.info(f"Successfully authenticated for private WS, subscribing to balances...");
						self.ws_account.send(json.dumps({"event":"subscribe", "channel":["balances"]}));
					else:
						self.error(f"Failed to authenticate for private WS");
				
				elif message["channel"] == "balances":
					data = message["data"];
					for update in data:
						symbol = update["currency"];
						_symbol = self.getGeneralSymbol(symbol);
						if _symbol is None: _symbol = symbol;
						
						self.wallets[symbol] = Decimal(update["available"]);
						self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
					
					self.info(self.wallets);
					try:
						self.updateWallet();
					except Exception as e:
						self.error(f"failed to update wallets, will try again; {str(e)}");
					if self.balanceCallback is not None:
						self.balanceCallback();

					if self.saveWalletBalanceCallback is not None:
						self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
			
			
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