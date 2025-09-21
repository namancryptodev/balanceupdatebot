import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import datetime;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Hitbtc(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="hitbtc",
   			url = "https://api.hitbtc.com/api/2/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger = logger
		);
		
		self.addSymbolMapping("USDT", "USD");
		
		self.reserved = {};
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://api.hitbtc.com/api/2/ws/public", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None or self.wallet_update_thread is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account = websocket.WebSocketApp(f"wss://api.hitbtc.com/api/2/ws/account", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		self.updateWallet();
		self.wallet_update_thread = Thread(target=self._walletUpdateFun, args=(5,));
		self.wallet_update_thread.start();
	
	
	## API calls & signing
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def generateHeaders(self, path, params, type):
		url = self.url + path;
		timestamp = str(int(time.time()));
		type = type.upper();
		
		msg = type + timestamp + path;
		
		if type == "GET":
			msg += urllib.parse.urlencode(params);
		elif type == "POST":
			msg += json.dumps(params);
		
		signature = hmac.new(self.secret.encode(), msg.encode(), hashlib.sha256).hexdigest();
		authstr = "HS256 " + base64.b64encode(b":".join([self.key.encode(), timestamp.encode(), signature.encode()])).decode().strip();
		
		return {"Authorization":authstr};
	
	def call(self, path, params=None, type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		
		headers = self.generateHeaders(path, params, type);
		
		if type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers, auth=(self.key, self.secret));
		elif type == "POST":
			res = requests.post(self.url+path, data=params, headers=headers, auth=(self.key, self.secret));
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("public/currency");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["currency"] if "currency" in x else x["id"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("public/symbol");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] if "symbol" in x else x["id"] for x in res];
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("trading/balance", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"]:(Decimal(x["available"])+Decimal(x["reserved"])) for x in res if (Decimal(x["available"])+Decimal(x["reserved"])) > Decimal()};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call(f"account/crypto/address/{symbol}", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call(f"account/crypto/address/{symbol}", type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def transfer(self, _symbol, amount, _to):
		self.info(f"transfer({_symbol}, {amount}, {_to}) call");
		
		amount = Decimal(str(amount));
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		if _to == "spot":
			to = "bankToExchange";
		elif _to == "wallet":
			to = "exchangeToBank";
		else:
			raise Exception(f"Invalid '_to' parameter '{_to}'; valid parameters [spot, wallet]");
		
		params = {
			"currency":symbol,
			"amount":str(amount),
			"type":to
		};
		
		try:
			res = self.call("account/transfer", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if symbol not in self.wallets: self.wallets[symbol] = Decimal();
		if _to == "spot":
			self.wallets[symbol] += amount;
		else:
			self.wallets[symbol] -= amount;
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		self.reserved[symbol] = amount;
		self.transfer(_symbol, amount, "wallet");
		
		params = {
			"currency":symbol,
			"amount":str(amount),
			"address":address,
			"includeFee":True
		}
		
		try:
			res = self.call("account/crypto/withdraw", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		tx_id = res["id"];
		tx = self.getTransaction(tx_id);
		
		del self.reserved[symbol];
		
		return tx["status"] != "failed", Decimal(tx["amount"]);
		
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
			self.info(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"symbol":symbol,
			"side":"buy" if amount > 0 else "sell",
			"timeInForce":order_type,
			"price":"{0:f}".format(price),
			"quantity":"{0:f}".format(abs(amount))
		}
		
		try:
			res = self.call("order", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.info(res);
		
		success = res["status"] == "filled";
		if success:
			amount = res["cumQuantity"];
		else:
			amount = Decimal();
		
		# self._traded = True;
		return amount;
	
	def getTransaction(self, id):
		self.info(f"getTransaction({id}) call");
		
		try:
			res = self.call(f"account/transactions/{id}", type="GET");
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
		
		id = None;
		i = 0;
		while id is None:
			if i not in self.channel_mapping: id = i;
			i += 1;
			
		self.addChannelMapping(id, _symbol);
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"method":"subscribeOrderbook", "params":{"symbol":symbol}, "id":id}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"method":"subscribeTicker", "params":{"symbol":symbol}, "id":id}));
			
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
		
		id = self.getChannel(_symbol);
		if id is None:
			self.info(f"\tfailed to find channel ID of {_symbol}");
			return ValueError(f"failed to find channel ID of {_symbol}");
		
		subscribe_data = [_symbol, type];
		if subscribe_data not in self.subscribed:
			self.info(f"\t{subscribe_data} not in list of known subscriptions");
			raise ValueError(f"{subscribe_data} not in the list of known subscriptions");
		
		self.info(f"\tunsubscribing from channel {id} [symbol: {_symbol}]");
		self.ws.send(json.dumps({"method":"unsubscribeOrderbook" if type == "orderbook" else "unsubscribeTicker", "params":{"symbol":symbol}}));
				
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
		self.info("WS Account opened");
		
		nonce = str(time.time());
		params = {
			"algo":"HS256",
			"pKey":self.key,
			"nonce":nonce,
			"signature":hmac.new(self.secret.encode(), nonce.encode(), hashlib.sha256).hexdigest()
		};
		
		self.ws_account.send(json.dumps({"method":"login", "params":params, "id":"login"}));
	
	def onTicker(self, message):
		params = message["params"]
		symbol = params["symbol"];
		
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
		
		self.ticker[symbol] = {"bid":Decimal(params["bid"]), "ask":Decimal(params["ask"])}
	
	def onOrderBook(self, message):
		try:
			params = message["params"];
			symbol = params["symbol"];
			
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
		
			timestamp = params["timestamp"];
			timestamp = datetime.datetime.strptime(timestamp, "%Y-%m-%dT%H:%M:%S.%fZ");
			epoch = time.mktime(timestamp.timetuple());
			offset = datetime.datetime.fromtimestamp(epoch) - datetime.datetime.utcfromtimestamp(epoch);
			timestamp += offset;
			timestamp = timestamp.timestamp()*1000;
		
			if message["method"] == "snapshotOrderbook":
				asks = {Decimal(x["price"]):Decimal(x["size"]) for x in params["ask"]};
				bids = {Decimal(x["price"]):Decimal(x["size"]) for x in params["bid"]};
				
				self.setOrderBook(symbol, asks, bids, update_time=timestamp);
					
				return;
			
			if symbol not in self.order_book:
				self.error(f"failed to update orderbook for {symbol}, no previous orderbook snapshot");
				return;
			
			asks = {Decimal(x["price"]):Decimal(x["size"]) for x in params["ask"]};
			bids = {Decimal(x["price"]):Decimal(x["size"]) for x in params["bid"]};
			
			self.updateOrderBook(symbol, asks, bids, update_time=timestamp);
			
		except:
			self.info(f"[OB ERROR] {traceback.format_exc()}");
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "method" not in message:
				return;
			
			if message["method"] == "ticker":
				return self.onTicker(message);
			
			if "Orderbook" in message["method"]:
				return self.onOrderBook(message);
			
			self.info(f"unexpected/unknown message: {message}");
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, message):
		params = message["params"];
		for currency in params:
			amount = Decimal(currency["available"]);
			symbol = currency["currency"];
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol;
			
			if symbol in self.reserved and self.reserved[symbol] > Decimal():
				amount -= self.reserved[symbol];
			
			if amount <= Decimal(): # ignore transfer if there's nothing to transfer after reserved amount deduction
				continue;
			
			try:
				self.transfer(symbol, amount, "spot");
				time.sleep(0.2);
			except:
				self.warning(f"failed to transfer {amount} {symbol} to spot wallet");
				continue;
			
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");

		self.updateWallet();
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if "id" in message:
				if message["id"] == "login":
					if "result" in message and message["result"]:
						self.info("[WS Account] logged in; subscribing to balance updates");
						
						self.ws_account.send(json.dumps({"method":"subscribeBalance", "params":{}, "id":"balance"}));
					else:
						self.info(f"[WS Account] failed to log in; {message['error']}");
					
					return;
					
				elif message["id"] == "balance":
					self.info("[WS Account] subscribed to balance updates");
					return;
			
			if "method" not in message and "id" not in message:
				self.warning(f"no 'method' nor 'id' provided in message; {message}; skipping message");
				return;
			
			if message["method"] == "balance":
				return self.onBalanceUpdate(message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");