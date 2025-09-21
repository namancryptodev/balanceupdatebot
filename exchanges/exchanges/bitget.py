import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import decimal;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;
from copy import copy;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bitget(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="bitget",
			url = "https://api.bitget.com",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		decimal.getcontext().prec = 84;
		
		self.passphrase = info.get("pass", "");
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self.ws_ping_thread = None;
		self._startOrderBookThreads();
		
		self.ping_targets = set();
	def _pingFun(self, interval):
		last = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time() - last < interval:
				continue;
			
			last = time.time();
			
			for ws in copy(self.ping_targets):
				try:
					ws.send("ping");
				except:
					self.error(f"while sending ping");
			
		self.ws_ping_thread = None;
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws.bitget.com/v2/ws/public", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		self.ping_targets.add(self.ws);
		
		if self.ws_ping_thread is None:
			self.ws_ping_thread = Thread(target=self._pingFun, args=(20,));
			self.ws_ping_thread.start();
		
		return True;
	
	def startPrivateWS(self):
		if self.key == "" or self.secret == "" or self.passphrase == "":
			self.error(f"Could not start private WebSocket connection without key/secret/passphrase");
			return False;
		
		if self.ws_account is not None:
			return False;
		
		self.info("Starting account WS...");
		self.ws_account = websocket.WebSocketApp("wss://ws.bitget.com/v2/ws/private", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		self.ping_targets.add(self.ws_account);
		
		if self.ws_ping_thread is None:
			self.ws_ping_thread = Thread(target=self._pingFun, args=(20,));
			self.ws_ping_thread.start();
		
		return True;
	
	
	## API calls & signing
	def generateHeaders(self, path, params, type):
		timestamp = str(int(time.time_ns()/1000000));
		toSign = timestamp + type + path;
		
		if len(params) > 0:
			if type == "GET":
				toSign += "?" + urllib.parse.urlencode(params);
			else:
				toSign += json.dumps(params);
		
		signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signed64 = base64.b64encode(signed);
		
		headers = {
			"ACCESS-KEY":self.key,
			"ACCESS-SIGN":signed64,
			"ACCESS-TIMESTAMP":timestamp,
			"ACCESS-PASSPHRASE":self.passphrase,
			"locale":"en-US"
		};
		
		if type == "POST":
			headers["Content-Type"] = "application/json";
		
		return headers;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		data = res.json();
		if res.status_code == 200:
			if "code" in data and data["code"] == "00000":
				return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		data = res.json();
		if res.status_code == 200:
			if "code" in data and data["code"] == "00000":
				return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0 or len(self.passphrase) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if params is None: params = {};
		headers = self.generateHeaders(path, params, _type);
		
		if _type == "GET":
			if len(params) > 0:
				url = self.url+path+"?"+urllib.parse.urlencode(params);
			else:
				url = self.url+path;
				
			res = requests.get(url, headers=headers);
			
		elif _type == "POST":
			res = requests.post(self.url+path, data=json.dumps(params) if len(params) > 0 else None, headers=headers);
		
		elif _type == "DELETE":
			res = requests.delete(self.url+path, data=json.dumps(params) if len(params) > 0 else None, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200:
			if "code" in data and data["code"] == "00000":
				return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("/api/v2/spot/public/coins");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["coin"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("/api/v2/spot/public/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("/api/v2/spot/public/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = {};
		price = {};
		for data in res:
			if "quantityPrecision" not in data or "pricePrecision" not in data: continue;
			
			amount[data["symbol"]] = Decimal(data["quantityPrecision"]);
			price[data["symbol"]] = Decimal(data["pricePrecision"]);
		
		return amount, price;
	
	def getWallets(self):
		self.info(f"getWallets() call");

		try:
			res = self.call("/api/v2/spot/account/assets", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["coin"].upper():(Decimal(x["available"])+Decimal(x["frozen"])) for x in res if (Decimal(x["available"])+Decimal(x["frozen"])) > 0.0};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		raise NotImplementedError("getDepositAddress() not implemented for BitGet");
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		return self.getDepositAddress(_symbol);
	
	def withdraw(self, _symbol, amount, address, chain=None):
		self.info(f"withdraw({_symbol}, {amount}, {address}, {chain}) call");
		_symbol = _symbol.upper();
		
		raise NotImplementedError("withdraw() not implemented for BitGet");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"coin":symbol,
			"transferType":"on_chain",
			"address":address,
			"size":str(round(amount, 8)),
			"chain":chain if chain is not None else "TRC20"
		};
		
		try:
			res = self.call("wallet/withdrawal", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		info = self.getWithdrawalInfo(symbol, res);
		self.info(info);
		
		return True, Decimal(str(amount))+Decimal(info["fee"]);
	
	def getWithdrawalInfo(self, symbol, id):
		self.info(f"getWithdrawalInfo({symbol}, {id}) call");
		
		params = {
			"coin":symbol,
			"startTime":int((time.time()-10)*1000),
			"endTime":int(time.time()*1000)
		};
		
		try:
			res = self.call("wallet/withdrawal-list", params=params, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for x in res:
			if x["id"] == id:
				return x;
		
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
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		params = {
			"symbol":symbol,
			"side":"buy" if amount > 0 else "sell",
			"orderType":"limit",
			"force":order_type,
			"price":"{0:f}".format(price),
			"size":"{0:f}".format(abs(amount))
		};
		
		try:
			res = self.call("/api/v2/spot/trade/place-order", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if "orderId" not in res:
			self.error(f"\tcall fail: order was not accepted by the engine; {params}");
			raise CallError(f"order was not accepted by the engine; {params}");
		
		time.sleep(0.2);
		
		order_id = res["orderId"];
		order_info = self.getOrderInfo(order_id);
		self.info(order_info);
		
		try: amount = Decimal(order_info["baseVolume"]);
		except: amount = Decimal();
		
		if "feeDetail" in order_info and len(order_info["feeDetail"]) > 0:
			fee_details = json.loads(order_info["feeDetail"]);
			for coin,details in fee_details.items():
				symbol_part = symbol[:len(coin)];
				
				if symbol_part == coin:
					amount += Decimal(str(details["totalFee"]));
		
		return amount;
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		params = {
			"orderId":orderid
		};
		
		try:
			res = self.call(f"/api/v2/spot/trade/orderInfo", params=params, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if len(res) > 1:
			self.warning(f"Found {len(res)} orders with ID '{orderid}'");
			self.warning(res);
		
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
			self.ws.send(json.dumps({"op":"subscribe", "args":[{"instType":"SPOT", "channel":"books", "instId":symbol}]}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"op":"subscribe", "args":[{"instType":"SPOT", "channel":"ticker", "instId":symbol}]}));
			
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
		
		self.info(f"\tunsubscribing from symbol {_symbol}");
		if type == "orderbook":
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[{"instType":"SPOT", "channel":"books", "instId":symbol}]}));
		else:
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[{"instType":"SPOT", "channel":"ticker", "instId":symbol}]}));
				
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
		
		if self.key == "" or self.secret == "" or self.passphrase == "":
			return;
		
		# sign to balance updates
		timestamp = int(time.time());
		method = "GET";
		path = "/user/verify";
		
		to_sign = f"{timestamp}{method}{path}";
		signed = hmac.new(self.secret.encode("utf-8"), to_sign.encode("utf-8"), hashlib.sha256).digest();
		signed64 = base64.b64encode(signed);
		
		request = {
			"op":"login",
			"args":[{
				"apiKey":self.key,
				"passphrase":self.passphrase,
				"timestamp":timestamp,
				"sign":signed64.decode()
			}]
		};
		
		self.ws_account.send(json.dumps(request));
	
	def onNotification(self, message):
		if "event" in message and message["event"] == "subscribe":
			symbol = message["arg"]["instId"];
			_symbol = self.getGeneralSymbol(symbol);
			self.info(f"handling subscription - {_symbol}");
			return;
		
		if "event" in message and message["event"] == "unsubscribe":
			symbol = message["arg"]["instId"];
			_symbol = self.getGeneralSymbol(symbol);
			self.info(f"handling unsubscription - {_symbol}");
	
			if message["arg"]["channel"] == "ticker" and symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			elif "books" in message["arg"]["channel"] and symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			return;
		
		self.warning(f"unknown/unexpected notification message; {message}");
	
	def onTicker(self, message):
		symbol_ws = message["arg"]["instId"];
		_symbol_ws = self.getGeneralSymbol(symbol_ws);
		symbol = _symbol_ws.replace("-ws", "");
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"[ERROR] failed to find general symbol for {symbol_ws}; can't handle ticker update");
			return;
		
		if [_symbol, "ticker"] not in self.subscribed:
			self.info(f"[WARNING] could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			return;
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {_symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = {"bid":Decimal(message["data"][0]["bestBid"]), "ask":Decimal(message["data"][0]["bestAsk"])};
	
	def onOrderBook(self, message):
		action = message["action"];
		symbol = message["arg"]["instId"];
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"[ERROR] failed to find general symbol for {symbol}; can't handle orderbook update");
			return;
		
		if [_symbol, "orderbook"] not in self.subscribed:
			self.info(f"[WARNING] could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			return;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in message["data"][0]["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in message["data"][0]["bids"]};
		
		if action == "snapshot":
			self.setOrderBook(symbol, asks, bids, int(message["ts"]));
		else:
			self.updateOrderBook(symbol, asks, bids, int(message["ts"]));
	
	def onMessage(self, message):
		try:
			if message == "pong":
				return;
			
			message = json.loads(message);
			
			if "event" in message:
				return self.onNotification(message);
			
			try: args = message["arg"];
			except: args = {};
			
			if "channel" in args:
				if args["channel"] == "ticker":
					return self.onTicker(message);
				
				if "books" in args["channel"]:
					return self.onOrderBook(message);
			
			self.warning("received unknown/unexpected message:", message);
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onNotificationAccount(self, message):
		if "event" in message and message["event"] == "subscribe":
			if message["arg"]["channel"] == "account":
				self.info("Successfully subscribed to account channel");
				return;
		
		if "event" in message and message["event"] == "login":
			if "code" in message and message["code"] == 0:
				self.info(f"Login to private WS successful, subscribing to account data...");
				
				request = {
					"op":"subscribe",
					"args":[{
						"instType":"SPOT",
						"channel":"account",
						"coin":"default"
					}]
				};
				
				self.ws_account.send(json.dumps(request));
			else:
				self.error(f"Failed to login to private WS");
			
			return;
		
		self.info("received unknown/unexpected message:", message);
	
	def onMessageAccount(self, message):
		try:
			if message == "pong":
				return;
			
			message = json.loads(message);
			
			if "event" in message:
				return self.onNotificationAccount(message);
			
			try: args = message["arg"];
			except: args = {};
			
			if "channel" in args:
				if args["channel"] == "account":
					return self.onAccount(message);
					
			self.warning("received unknown/unexpected message:", message);
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onAccount(self, message):
		data = message["data"];
		for info in data:
			symbol = info["coin"];
			amount = Decimal(info["available"]);
			
			self.wallets[symbol] = amount;
			self.info(f"Updated wallet balance for {symbol}, new balance: {self.wallets[symbol]}");

		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
   
		try:
			self.updateWallet();
		except Exception as e:
			self.error(f"failed to update wallets, will try again; {str(e)}");
