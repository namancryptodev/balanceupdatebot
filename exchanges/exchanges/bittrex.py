import time, json, traceback;
import requests;
import hashlib, hmac, base64, uuid;

from threading import Thread, Lock;
from decimal import Decimal;
from copy import deepcopy;
from zlib import decompress, MAX_WBITS

from signalr import Connection;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bittrex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="bittrex",
			url = "https://api.bittrex.com/v3",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.order_book_buffer_internal = {};
		
		self.precision_price = self.getFilters();
		if len(self.precision_price) == 0: raise Exception("[ERROR] [Bittrex] failed to get market filters");
		
		self._startOrderBookThreads();
		
		self._connection_id = 0;
		self.connection = None;
		self.old_connection = None;
		
		self.last_heartbeat = 0;
		# self._connect();
		
		self._order_book_requests = [];
		
	def startWS(self):
		if self.ws is not None:
			return False;
	
		self._connect();
		return True;
		
	def startPrivateWS(self):
		pass; # TODO: split authentication in _connect()
	
	def _connect(self):
		self.info("_connect() call with id", self._connection_id);
		
		self._connection_id += 1;
		id = self._connection_id;
		
		def _heartbeat():
			self.heartbeat(id);
		
		def _onTicker(ticker):
			self.onTicker(ticker, id);
		
		def _onOrderBook(update):
			self.onOrderBook(update, id);
		
		def _onBalanceUpdate(update):
			self.onBalanceUpdate(update, id);
		
		def _onAuthExpire():
			self.onAuthExpire(id);
		
		if self.connection is not None:
			self.old_connection = self.connection; # store previous connection, so we can close it after opening a new one
		
		self.order_book_buffer_internal = {};
	
		self.connection = Connection("https://socket-v3.bittrex.com/signalr", session=requests.Session());
		self.hub = self.connection.register_hub("c3");
		
		self.connection.starting += self.onOpen;
		self.connection.stopping += self.onClose;
		self.connection.error += self.onError;
		self.connection.start();
		
		self.hub.client.on("heartbeat", _heartbeat);
		self.hub.client.on("ticker", _onTicker);
		self.hub.client.on("orderBook", _onOrderBook);
		self.hub.client.on("balance", _onBalanceUpdate);
		self.hub.client.on("authenticationExpiring", _onAuthExpire);
		
		self.hub.server.invoke("Authenticate", *self.getAuthArgs());
		self.hub.server.invoke("Subscribe", ["heartbeat", "balance"]);
		self.updateWallet();
		
		self.last_heartbeat = time.time();
		self.heartbeat_thread = Thread(target=self.heartbeat_check);
		self.heartbeat_thread.start();
		
		if self.old_connection is not None: # close old connection, and resub to everything
			subscriptions = deepcopy(self.subscribed);
			self.subscribed = [];
			
			self.info("[RESTART] subscribing to", subscriptions);
			for subscription in subscriptions:
				try:
					self.subscribe(subscription[0], type=subscription[1]);
				except Exception as e:
					self.info(f"\tfailed to subscribe to {subscription}; {str(e)}");
			
			self.old_connection.close();
			self.old_connection = None;
		
	def heartbeat_check(self):
		while self.running and time.time() - self.last_heartbeat < 8:
			time.sleep(0.5);
		
		if not self.running: # do not reconnect if we want to close
			return;
		
		self.info(f"No heartbeat received in {round(time.time() - self.last_heartbeat, 2)} seconds, restarting...");
		self._connect(); # create new connection and exit thread
	
	## API calls & signing
	def getAuthArgs(self):
		timestamp = str(int(time.time()*1000));
		random_content = str(uuid.uuid4());
		content = timestamp + random_content;
		signed_content = hmac.new(self.secret.encode("utf-8"), content.encode("utf-8"), hashlib.sha512).hexdigest();
		
		return (self.key, timestamp, random_content, signed_content);
		
	def generateHeaders(self, content):
		headers = {};
		headers["Content-Type"] = "application/json";
		headers["Api-Key"] = self.key;
		headers["Api-Timestamp"] = str(int(time.time()*1000));
		headers["Api-Content-Hash"] = hashlib.sha512(content.encode("utf-8")).hexdigest();
		
		return headers;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json(), res.headers;
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def call(self, path, params=None, type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		
		rawParams = json.dumps(params) if len(params) > 0 else "";
		headers = self.generateHeaders(rawParams);
		
		toSign = "".join([headers["Api-Timestamp"], self.url+path, type, headers["Api-Content-Hash"]]);
		headers["Api-Signature"] = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha512).hexdigest();
		
		if type == "GET":
			res = requests.get(self.url+path, params=json.dumps(params) if len(params) > 0 else None, headers=headers);
		elif type == "POST":
			res = requests.post(self.url+path, data=json.dumps(params), headers=headers);
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200 or res.status_code == 201:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res,_ = self.get("/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res,_ = self.get("/markets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res,_ = self.get("/markets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["symbol"]:x["precision"] for x in res};
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("/balances", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currencySymbol"].upper():Decimal(x["total"]) for x in res if Decimal(x["total"]) > 0.0};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call(f"/addresses/{symbol}", type="GET");
		except NotFoundError as nfe:
			if type(nfe.res) == dict and "code" in nfe.res and nfe.res["code"] == "NOT_FOUND":
				self.info(f"\tdeposit address for {symbol} does not exist yet");
				raise NoDepositAddressError(f"deposit address for {symbol} does not exist yet");
		
			self.error(f"\tcall fail: {str(nfe)}");
			raise;
		
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if res["status"] == "REQUESTED":
			self.info(f"\tgeneration of deposit address for {symbol} has been requested");
			raise DepositAddressRequestedError(f"generation of deposit address for {symbol} has been requested");
		
		return res["cryptoAddress"];
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("/addresses", type="POST", params={"currencySymbol":symbol});
		except OperationError as oe:
			if type(oe.res) == dict and "code" in oe.res and oe.res["code"] == "CRYPTO_ADDRESS_ALREADY_EXISTS":
				return self.getDepositAddress(_symbol);
		
			self.error(f"\tcall fail: {str(nfe)}");
			raise;
			
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if res["status"] == "REQUESTED":
			self.info(f"\tgeneration of deposit address for {symbol} has been requested");
			return None;
		
		return res["cryptoAddress"];
		
	def getOrderBookAPI(self, _symbol, depth=25):
		self.info(f"getOrderBookAPI({_symbol}, {depth}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise ValueError(f"unknown symbol {_symbol}");
		
		try:
			res,headers = self.get(f"/markets/{symbol}/orderbook", {"depth":depth});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			"asks":{Decimal(x["rate"]):Decimal(x["quantity"]) for x in res["ask"]},
			"bids":{Decimal(x["rate"]):Decimal(x["quantity"]) for x in res["bid"]},
			"sequence":int(headers["Sequence"])
		};
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"currencySymbol":symbol,
			"quantity":str(amount),
			"cryptoAddress":address,
		};
		
		try:
			res = self.call("/withdrawals", params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		invalid = ["ERROR_INVALID_ADDRESS", "CANCELLED"];
		return res["status"] not in invalid, Decimal(res["quantity"]);
		
	def order(self, _symbol, price, amount, _type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {_type}) call");
		
		order_type = None;
		_type = _type.lower();
		if _type == "limit":
			order_type = "GOOD_TIL_CANCELLED";
		elif _type == "fok":
			order_type = "FILL_OR_KILL";
		elif _type == "ioc":
			order_type = "IMMEDIATE_OR_CANCEL";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{_type}'");
			raise ValueError(f"unknown order type '{_type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		amount = Decimal(str(amount));
		price = Decimal("{0:f}".format(price));
		
		if symbol in self.precision_price:
			price = self._floor(price, self.precision_price[symbol]);
		
		params = {
			"marketSymbol":symbol,
			"direction":"BUY" if amount > 0 else "SELL",
			"type":"LIMIT",
			"quantity":"{0:f}".format(abs(amount)),
			"limit":"{0:f}".format(price),
			"timeInForce":order_type
		}
		
		try:
			res = self.call("/orders", params, type="POST");
		except CallError as ce:
			if type(ce.res) == dict and "code" in ce.res and ce.res["code"] == "FILL_OR_KILL_NOT_MET":
				return False, Decimal();
			
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return abs(Decimal(res["fillQuantity"]));
		
	
	## WEBSOCKET FUNCTIONS
	def subscribe(self, _symbol, type="orderbook", i=0):
		self.info(f"subscribe({_symbol}, {type}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tsubscribe fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		type = type.lower();
		if [_symbol, type] in self.subscribed:
			self.info(f"\texchange is already subscribed to {_symbol} as {type}; skipping...");
			return;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			if symbol in self.order_book_buffer_internal: del self.order_book_buffer_internal[symbol];
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.hub.server.invoke("Subscribe", [f"orderbook_{symbol}_25"]);
			self._order_book_requests.append(symbol);
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.hub.server.invoke("Subscribe", [f"ticker_{symbol}"]);
			
		else:
			self.info(f"\tsubscribe fail: invalid subscribe type '{type}'");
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
			self.info(f"\t{subscribe_data} not in the list of known subscriptions");
			raise ValueError(f"{subscribe_data} not in the list of known subscriptions");
		
		self.info(f"\tunsubscribing from symbol: {_symbol}");
		self.hub.server.invoke("Unsubscribe", [f"orderbook_{symbol}_25" if type == "orderbook" else f"ticker_{symbol}"]);
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
			
		if type == "orderbook" and symbol in self.order_book_buffer_internal:
			del self.order_book_buffer_internal[symbol];
			self.info(f"\tremoved {symbol} from orderbook buffer");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	def process_message(self, message):
		try:
			try: decompressed_msg = decompress(base64.b64decode(message, validate=True), -MAX_WBITS);
			except SyntaxError: decompressed_msg = decompress(base64.b64decode(message, validate=True));
		except:
			self.info(traceback.format_exc());
			return None;
		
		return json.loads(decompressed_msg.decode());
	
	def close(self):
		Exchange.close(self);
		
		while True:
			try:
				if self.connection is not None:
					self.connection.close();
				
				break;
			except:
				time.sleep(0.1);
	
	
	## WEBSOCKET CALLBACKS
	def onOpen(self):
		pass; # overwrite onOpen function, because we restart in a custom thread
	
	def onError(self, error):
		self.info("[WS ERROR]");
		self.connection.close();
		self.connection.is_open = False;
		self.info("[WS ERROR]", error);
	
	def heartbeat(self, id):
		if id != self._connection_id:
			self.warning("heartbeat received from old connection, skipping");
			return;
		
		self.last_heartbeat = time.time();
	
	def onAuthExpire(self, id):
		self.info("reauth required");
		if id != self._connection_id:
			self.warning("Reauth requested from old connection, skipping");
			return;
		
		self.hub.server.invoke("Authenticate", *self.getAuthArgs());
	
	def onTicker(self, ticker, id):
		if id != self._connection_id:
			self.warning("Ticker update received from old connection, skipping");
			return;
			
		ticker = self.process_message(ticker);
		if ticker is None:
			self.error("failed to decompress ticker update message");
			return;
		
		symbol = ticker["symbol"];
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
			
		self.ticker[symbol] = {"bid":Decimal(ticker["bidRate"]), "ask":Decimal(ticker["askRate"])};
	
	def onOrderBook(self, update, id):
		if id != self._connection_id:
			self.warning("Orderbook update received from old connection, skipping");
			return;
			
		try:
			update = self.process_message(update);
			if update is None:
				self.error("failed to decompress orderbook update message");
				return;
			
			symbol = update["marketSymbol"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle orderbook update");
				return;
			
			if [_symbol, "orderbook"] not in self.subscribed:
				self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
				
				if symbol in self.order_book:
					self.removeOrderBook(symbol);
					self.info(f"\tremoved {symbol} from orderbook");
				
				if symbol in self.order_book_buffer_internal:
					del self.order_book_buffer_internal[symbol];
					self.info(f"\tremoved {symbol} from orderbook buffer");
				
				return;
			
			if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
				self.info(f"onOrderBook() callback for {_symbol}");
				self.last_ob_update[symbol] = time.time();
			
			if symbol not in self.order_book:
				self.info(symbol, "not in orderbook, queueing");
				
				if symbol not in self.order_book_buffer_internal:
					self.order_book_buffer_internal[symbol] = [];
				
				self.order_book_buffer_internal[symbol].append(update);
				
				if symbol in self._order_book_requests and len(self.order_book_buffer_internal[symbol]) >= 3:
					self.info("requesting orderbook for", symbol);
					
					self._order_book_requests.remove(symbol);
					
					ob = self.getOrderBookAPI(_symbol);
					self.setOrderBook(symbol, ob["asks"], ob["bids"], custom_data={"sequence":ob["sequence"]});
				
				return;
			
			if symbol in self.order_book_buffer_internal:
				# self.info("managing queued updates for", symbol);
			
				if self.order_book[symbol]["sequence"] < self.order_book_buffer_internal[symbol][0]["sequence"]:
					self.info("first queued update is late, adding request for new orderbook", self.order_book[symbol]["sequence"], self.order_book_buffer_internal[symbol][0]["sequence"]);
					self.info("queued updates:", self.order_book_buffer_internal[symbol]);
				
					self.order_book_buffer_internal[symbol].append(update);
					self.removeOrderBook(symbol);
					self._order_book_requests.append(_symbol);
					
					return;
				
				for order in self.order_book_buffer_internal[symbol]:
					# self.info(f"handling queued update for {symbol} - {order}");
					
					if order["sequence"] <= self.order_book[symbol]["sequence"]:
						self.info(f"[{_symbol}] update seq number is too low, skipping");
						continue;
					
					asks = {Decimal(x["rate"]):Decimal(x["quantity"]) for x in order["askDeltas"]};
					bids = {Decimal(x["rate"]):Decimal(x["quantity"]) for x in order["bidDeltas"]};
					
					# self.info("[RECEIVED]", order);
					# self.info("[PROCESSED]", asks, "/", bids);
					
					self.updateOrderBook(symbol, asks, bids);
					self.order_book[symbol]["sequence"] = order["sequence"];
				
				del self.order_book_buffer_internal[symbol];
			
			if update["sequence"] != self.order_book[symbol]["sequence"] + 1:
				self.error(f"[{_symbol}] invalid sequence {update['sequence']} / {self.order_book[symbol]['sequence']}");
				
				if update["sequence"] < self.order_book[symbol]["sequence"] and self.order_book[symbol]["sequence"] - update["sequence"] > 10:
					self.removeOrderBook(symbol);
					self._order_book_requests.append(_symbol);
					self.order_book_buffer_internal[symbol] = {};
					
				return;
			
			asks = {Decimal(x["rate"]):Decimal(x["quantity"]) for x in update["askDeltas"]};
			bids = {Decimal(x["rate"]):Decimal(x["quantity"]) for x in update["bidDeltas"]};
					
			# self.info("[RECEIVED]", update);
			# self.info("[PROCESSED]", asks, "/", bids);
			
			self.updateOrderBook(symbol, asks, bids);
			self.order_book[symbol]["sequence"] = update["sequence"];
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, update, id):
		if id != self._connection_id:
			self.warning("Balance update received from old connection, skipping");
			return;
		
		try:
			update = self.process_message(update);
			if update is None:
				self.error("failed to decompress balance update message");
				return;
				
			data = update["delta"];
			symbol = data["currencySymbol"];
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.wallets[symbol] = Decimal(data["available"]);
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
			if self.balanceCallback is not None:
				self.balanceCallback();

			if self.saveWalletBalanceCallback is not None:
				self.saveWalletBalanceCallback(self.exchange_name, self.wallets)


			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");