import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Ascendex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="ascendex",
			url = "https://ascendex.com/api/pro/v1/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.group = info.get("group", "");
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.ws = websocket.WebSocketApp("wss://ascendex.com/api/pro/v1/stream", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.updateWallet();
		self.ws_account = websocket.WebSocketApp(f"wss://ascendex.com/{self.group}/api/pro/v1/stream", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
	
	## API calls & signing
	def generateHeaders(self, path):
		timestamp = str(int(time.time()*1000));
		toSign = timestamp + path;
		
		signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signed64 = base64.b64encode(signed);
		
		headers = {
			"x-auth-key":self.key,
			"x-auth-signature":signed64.decode("utf-8"),
			"x-auth-timestamp":timestamp,
			"Content-Type":"application/json"
		};
		
		return headers;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		data = res.json();
		if res.status_code == 200 and data["code"] == 0:
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		data = res.json();
		if res.status_code == 200 and data["code"] == 0:
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def call(self, path, params=None, _type="GET", _use_group=False, _custom_path=None):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if params is None: params = {};
		headers = self.generateHeaders(_custom_path or path);
		
		url = self.url if not _use_group else f"https://ascendex.com/{self.group}/api/pro/v1/";
		
		if _type == "GET":
			res = requests.get(url+path, params=params, headers=headers);
			
		elif _type == "POST":
			res = requests.post(url+path, data=json.dumps(params) if len(params) > 0 else None, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200 and data["code"] == 0:
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("assets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["assetCode"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("products");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("ticker");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"].replace("/", ""): {
				"last":Decimal(x["close"]),
				"ask":Decimal(x["ask"][0] or 0),
				"bid":Decimal(x["bid"][0] or 0),
				"volume":Decimal(x["volume"])*Decimal(x["close"])
			}
			for x in res};
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("products");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		precision_amount = {};
		precision_price = {}
		
		for x in res:
			precision_amount[x["symbol"]] = Decimal(x["lotSize"]);
			precision_price[x["symbol"]] = Decimal(x["tickSize"]);
		
		return precision_amount, precision_price;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("cash/balance", _type="GET", _use_group=True, _custom_path="balance");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["asset"]:Decimal(x["totalBalance"]) for x in res};
		
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("wallet/deposit/address", params={"asset":symbol}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res["address"]:
			if address["blockchain"] == "ERC20":
				return address["address"];
		
		return res["address"][0]["address"];
	
	def generateDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		
		return self.getDepositAddress(_symbol);
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		
		raise ManualWithdrawRequiredError(f"Withdraw function is not supported by AscendEx");
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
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
			"time":str(int(time.time()*1000)),
			"symbol":symbol,
			"side":"buy" if amount > 0 else "sell",
			"orderType":"limit",
			"timeInForce":order_type,
			"orderQty":"{0:f}".format(abs(amount)),
			"orderPrice":"{0:f}".format(price)
		};
		
		try:
			res = self.call("cash/order", params=params, _type="POST", _use_group=True, _custom_path="order");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		order_id = res["info"]["orderId"];
		order_info = None;
		
		start = time.time();
		while order_info is None and time.time()-start < 2.5:
			time.sleep(0.5);
			order_info = self.getOrderInfo(order_id);
		
		try: amount = Decimal(order_info["cumFilledQty"]);
		except: amount = Decimal();
	
		return amount;
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		try:
			res = self.call("cash/order/status", params={"orderId":orderid}, _type="GET", _use_group=True, _custom_path="order/status");
		except CallError as ce:
			error = ce.json();
			if error.get("code", 0) == 300006: # handle INVALID_ORDER_ID, return None order
				res = None;
			else:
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
			self.ws.send(json.dumps({"op":"sub", "ch":f"depth:{symbol}"}));
			time.sleep(0.1);
			self.ws.send(json.dumps({"op":"req", "action":"depth-snapshot", "args":{"symbol":symbol}}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"op":"sub", "ch":f"bbo:{symbol}"}));
			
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
		
		if type == "orderbook":
			self.ws.send(json.dumps({"op":"unsub", "ch":f"depth:{symbol}"}));
		else:
			self.ws.send(json.dumps({"op":"unsub", "ch":f"bbo:{symbol}"}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onSubNotification(self, message):
		if "ch" not in message:
			self.error(f"Received sub notification without channel field: {message}");
			return;
	
		type,symbol = message["ch"].split(":");
		if type != "depth" and type != "bbo":
			self.info(f"nothing to handle for {type} subscription type");
			return;
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.warning(f"could not find general symbol for {symbol}; can't handle subscription");
			return;
		
		channel = self.getChannel(_symbol);
		self.info(f"handling subscription - {_symbol}, {channel}");
	
	def onUnsubNotification(self, message):
		if "ch" not in message:
			self.error(f"Received sub notification without channel field: {message}");
			return;
		
		type,symbol = message["ch"].split(":");
		if type != "depth" and type != "bbo":
			self.info(f"nothing to handle for {type} unsubscription type");
			return;
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"\t[ERROR] could not find general symbol for {symbol}, can't remove channel mapping");
			return;
		
		channel = self.getChannel(_symbol);
		
		self.info(f"handling unsubscription - {_symbol}, {channel}");
			
		if type == "bbo" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "depth" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.removeChannelMapping(None, _symbol);
		self.info(f"\tremoved channel mapping for {_symbol}");
	
	def onTicker(self, symbol, data):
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
		
		self.ticker[symbol] = {"bid":Decimal(data["bid"][0]), "ask":Decimal(data["ask"][0])};
	
	def onOrderBook(self, symbol, data):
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
		
		if symbol in self.order_book:
			if data["seqnum"] <= self.order_book[symbol]["seqnum"]:
				self.info("dropping outdated orderbook update message");
				return;
			
			if data["seqnum"] - self.order_book[symbol]["seqnum"] > 1:
				self.info("seqnum skipped");
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in data["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in data["bids"]};
		
		self.updateOrderBook(symbol, asks, bids, data["ts"]);
		if symbol in self.order_book:
			self.order_book[symbol]["seqnum"] = data["seqnum"];
	
	def onOrderBookSnapshot(self, symbol, data):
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
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in data["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in data["bids"]};
		
		self.setOrderBook(symbol, asks, bids, data["ts"]);
		self.order_book[symbol]["seqnum"] = data["seqnum"];
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "m" not in message:
				self.info(f"[WS ERROR] unknown message received; missing 'm' field; {message}");
				return;
			
			if message["m"] == "connected":
				self.info(f"Successfully connected to the WS!");
				return;

			if message["m"] == "balance":
				return self.onBalanceUpdate(message['data']);
			
			if message["m"] == "ping":
				self.ws.send(json.dumps({"op":"pong"}));
				return;
			
			if message["m"] == "sub":
				return self.onSubNotification(message);
			
			if message["m"] == "unsub":
				return self.onUnsubNotification(message);
			
			if message["m"] == "bbo":
				return self.onTicker(message["symbol"], message["data"]);
			
			if message["m"] == "depth-snapshot":
				return self.onOrderBookSnapshot(message["symbol"], message["data"]);
			
			if message["m"] == "depth":
				return self.onOrderBook(message["symbol"], message["data"]);
			
			self.info("unexpected message received:", message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, data):
		symbol = data["a"];
		amount = Decimal(data["ab"]);
		
		has_changed = False;
		if symbol not in self.wallets or amount != self.wallets[symbol]:
			has_changed = True;
		
		is_deposit = symbol not in self.wallets or amount > self.wallets[symbol];
		
		if not has_changed: return;
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None: _symbol = symbol;
		
		self.wallets[symbol] = amount;
		self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		self.info(self.wallets);


		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
		
		return; # TODO: handle trade_queue, we don't need it yet
		
		if not is_deposit:
			self.info(f"new withdrawal for {symbol} detected");
			return;
		
		to_delete = None;
		for pair,trade_info in self.trade_queue.items():
			try: token,quote = pair.split("-");
			except: continue;
			
			if symbol != token: continue;
			if self.wallets[token] < trade_info[1]: continue;
			
			local_pair = self.getLocalSymbol(pair);
			if local_pair is None:
				self.info(f"\t[ERROR] failed to find a local pair name for {pair}");
				continue;
			
			try:
				self.sell(pair, trade_info[0], trade_info[1], "limit");
				to_delete = pair;
			except Exception as e:
				self.info(f"\t[ERROR] failed to add a limit trade to sell {trade_info[1]} of {pair} @ {trade_info[0]}; reason: {str(e)}");
				continue;
				
			break;
			
		if to_delete is not None and to_delete in self.trade_queue:
			del self.trade_queue[to_delete];
	
	def onOrderUpdate(self, message):
		symbol = message["s"];
		token,quote = symbol.split("/");
		
		self.wallets[token] = Decimal(message["bab"]);
		self.wallets[quote] = Decimal(message["qab"]);
		self.info(f"Updated wallet balance for {token}, new balance: {self.wallets[token]}");
		self.info(f"Updated wallet balance for {quote}, new balance: {self.wallets[quote]}");
		self.info(self.wallets);
		
		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			if "m" not in message:
				self.info(f"[WS ERROR] unknown message received; missing 'm' field; {message}");
				return;
			
			if message["m"] == "connected":
				self.info(f"Successfully connected to the private WS! Authenticating...");
				
				headers = self.generateHeaders("stream");
				self.ws_account.send(json.dumps({"op":"auth", "t":headers["x-auth-timestamp"], "key":self.key, "sig":headers["x-auth-signature"]}));
				
				return;
			
			if message["m"] == "auth":
				if message["code"] == 0:
					self.info(f"Successfully authenticated, subscribing to balance channel...");
					self.ws_account.send(json.dumps({"op": "sub", "ch":"order:cash"}));
				else:
					self.info(f"Failed to authenticate to private stream; {message}");
				return;
			
			if message["m"] == "ping":
				self.ws_account.send(json.dumps({"op":"pong"}));
				return;
			
			if message["m"] == "sub":
				self.info(f"Sub notification received; {message}");
				return;
			
			if message["m"] == "unsub":
				self.info(f"Unsub notification received; {message}");
				return;
			
			if message["m"] == "balance":
				return self.onBalanceUpdate(message["data"]);
			
			if message["m"] == "order":
				return self.onOrderUpdate(message["data"]);
			
			self.info("unexpected message received:", message);

			try:
				self.updateWallet();
			except Exception as e:
				self.error(f"failed to update wallets, will try again; {str(e)}");				
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
