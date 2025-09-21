import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import decimal;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Kucoin(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			
   			exchange_name ="kucoin",
      		url = "https://api.kucoin.com/api/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		decimal.getcontext().prec = 84;
		
		self.wallet_main = {};
		
		self.passphrase = info.get("pass", "");
		self.ws_info = {"public":{}, "private":{}};
		
		self.precision_amount, self.precision_price = self.getFilters();
		
		self._startOrderBookThreads();
	
	def updateWallet(self):
		Exchange.updateWallet(self);
		
		self.wallet_main = self.getWallets("main");
		self.info("Main wallet:", self.wallet_main);
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws_thread = Thread(target=self._wsThread, args=(self.onOpen, self.onClose, self.onMessage, self.onError));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account_thread = Thread(target=self._wsThread, args=(self.onOpenAccount, self.onCloseAccount, self.onMessageAccount, self.onErrorAccount, "private"));
		self.ws_account_thread.start();
		
		while self.ws_account is None or not self.ws_account.sock.connected: # TODO: maybe add time limit?
			time.sleep(1);
		
		self.transferAllMainToTrade();
		time.sleep(0.5); # for the server to handle transfer
		
	
	def _pingThread(self, ws, ws_info):
		while ws_info["running"] and self.running:
			time.sleep(0.5);
			
			if time.time() - ws_info["last_ping"] > ws_info["timeout"] and ws_info["last_pong"] < ws_info["last_ping"]:
				self.info(ws_info["last_ping"], ws_info["last_pong"], ws_info["timeout"]);
				self.info("[INFO] pong not received, ending thread");
				ws.close();
				break;
			
			if time.time() - ws_info["last_ping"] < ws_info["interval"]:
				continue;
			
			try:
				ws.send(json.dumps({"id":str(int(time.time()*1000)), "type":"ping"}));
			except:
				continue;
			
			ws_info["last_ping"] = time.time();
		
		try:
			self.info("[INFO] ping thread ended", ws_info["type"]);
			ws_info["thread"] = None;
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
			ws_info["thread"] = None;
	
	def _wsThread(self, on_open, on_close, on_message, on_error, ws_type="public"):
		while self.running:
			ws_info = self.getPublicWSToken() if ws_type == "public" else self.getPrivateWSToken();
			ws_server = ws_info["instanceServers"][0];
			url = ws_server["endpoint"]+"?token="+ws_info["token"];
			
			# ws_info_internal = self.ws_info[ws_type];
			ws_info_internal = {};
			ws_info_internal["running"] = True;
			ws_info_internal["interval"] = (Decimal(ws_server["pingInterval"])/1000)-2;
			ws_info_internal["timeout"] = Decimal(ws_server["pingTimeout"])/1000;
			ws_info_internal["last_ping"] = time.time();
			ws_info_internal["last_pong"] = time.time();
			ws_info_internal["type"] = ws_type;
			
			self.ws_info[ws_type] = ws_info_internal;
			
			ws = websocket.WebSocketApp(url, on_open=on_open, on_close=on_close, on_message=on_message, on_error=on_error);
			if ws_type == "public":
				self.ws = ws;
			else:
				self.ws_account = ws;
			
			ws_info_internal["thread"] = Thread(target=self._pingThread, args=(ws, ws_info_internal));
			ws_info_internal["thread"].daemon = True;
			ws_info_internal["thread"].start();
			
			ws.run_forever();
			
			ws_info_internal["running"] = False;
			
			self.info(f"Waiting for {ws_type} ping thread to end...");
			while ws_info_internal["thread"] is not None:
				time.sleep(0.5);
			self.info(f"...{ws_type} ping thread ended");
	
	
	## API calls & signing
	def generateHeaders(self, path, params, type):
		type = type.lower();
		
		timestamp = str(int(time.time()*1000));
		toSign = timestamp + type.upper() + "/api/" + path;
		
		if len(params) > 0:
			if type == "get":
				toSign += "?" + urllib.parse.urlencode(params);
			else:
				toSign += json.dumps(params);
		
		signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signed64 = base64.b64encode(signed);
		
		passphrase_signed = hmac.new(self.secret.encode("utf-8"), self.passphrase.encode("utf-8"), hashlib.sha256).digest();
		passphrase_signed64 = base64.b64encode(passphrase_signed);
		
		headers = {
			"KC-API-SIGN":signed64,
			"KC-API-TIMESTAMP":timestamp,
			"KC-API-KEY":self.key,
			"KC-API-PASSPHRASE":passphrase_signed64,
			"KC-API-KEY-VERSION":"2"
		};
		
		if type.lower() == "post" and len(params) > 0:
			headers["Content-Type"] = "application/json";
		
		return headers;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		data = res.json();
		if res.status_code == 200:
			if "code" in data and data["code"] == "200000":
				return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		data = res.json();
		if res.status_code == 200:
			if "code" in data and data["code"] == "200000":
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
			if "code" in data and data["code"] == "200000":
				return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("v3/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["currency"] for x in res];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("v2/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("v2/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = {};
		price = {};
		for data in res:
			if "baseIncrement" not in data or "priceIncrement" not in data: continue;
			
			amount[data["symbol"]] = Decimal(data["baseIncrement"]);
			price[data["symbol"]] = Decimal(data["priceIncrement"]);
		
		return amount, price;
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("v1/market/allTickers");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"].replace("-", ""): {
				"last":Decimal(x["last"]),
				"ask":Decimal(x["buy"] or 0),
				"bid":Decimal(x["sell"] or 0),
				"volume":Decimal(x["volValue"])
			}
			for x in res["ticker"]};
		
	def getWithdrawalFees(self):
		self.info("getWithdrawalFees() call");
		
		try:
			res = self.get("v1/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"]:Decimal(x["withdrawalMinFee"]) for x in res};
	
	def getWallets(self, _type="trade"):
		self.info(f"getWallets({_type}) call");
		
		try:
			res = self.call("v1/accounts", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"].upper():Decimal(x["balance"]) for x in res if Decimal(x["available"]) > 0.0 and x["type"] == _type};
		
	def transferToWallet(self, _symbol, amount, _from, to):
		self.info(f"transferToWallet({_symbol}, {amount}, {_from}, {to}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		precision = self.getWithdrawalPrecision(_symbol);
		amount = Decimal(str(amount));
		
		amount = amount.quantize(precision, decimal.ROUND_DOWN);
		
		params = {
			"clientOid":str(int(time.time()*1000)),
			"currency":symbol,
			"from":_from,
			"to":to,
			"amount":str(amount)
		};
		
		try:
			res = self.call("v2/accounts/inner-transfer", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return amount;
	
	def transferAllMainToTrade(self):
		self.info("transferAllMainToTrade() call");
		
		try:
			res = self.call("v1/accounts", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for x in res:
			if x["type"] != "main": continue;
			if Decimal(x["available"]) == 0: continue;
			
			try:
				res = self.transferToWallet(x["currency"], x["available"], "main", "trade");
				self.info(f"\ttransferred {res} of '{x['currency']}' from 'main' to 'trade' wallet");
			except CallError as ce:
				self.error(f"\tfailed to transfer {x['available']} of '{x['currency']}' from 'main' to 'trade' wallet: {str(ce)}");
				self.error(traceback.format_exc());
			except Exception as e:
				self.error(f"\t[UNKNOWN ERROR] failed to transfer {x['available']} of '{x['currency']}' from 'main' to 'trade' wallet: {str(e)}");
				self.error(traceback.format_exc());
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v1/deposit-addresses", params={"currency":symbol}, _type="GET");
		except CallError as ce:
			if type(ce.res) == dict and "code" in ce.res and ce.res["code"] == "204000":
				self.info(f"\tdeposit address for {symbol} does not exist yet");
				raise NoDepositAddressError(f"deposit address for {symbol} does not exist yet");
		
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"]
	
	def generateDepositAddress(self, _symbol):
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v1/deposit-addresses", params={"currency":symbol}, _type="POST");
		except CallError as ce:
			if type(ce.res) == dict and "code" in ce.res and ce.res["code"] == "260000":
				return self.getDepositAddress(_symbol);
			
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		precision = self.getWithdrawalPrecision(_symbol);
		amount = Decimal(str(amount));
		
		amount = amount.quantize(precision, decimal.ROUND_DOWN);
		
		wallet_amount = self.getWalletAmount(symbol, "main");
		
		self.transferToWallet(symbol, amount-wallet_amount, "trade", "main");
		
		while symbol not in self.wallet_main or self.wallet_main[symbol].quantize(precision, decimal.ROUND_DOWN) < amount:
			time.sleep(0.1);
		
		params = {
			"currency":symbol,
			"address":address,
			"amount":str(amount)
		};
		
		try:
			res = self.call("v1/withdrawals", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if "withdrawalId" not in res:
			self.info(f"\tcall error: unexpected error; {res}; {params}");
			raise CallError(f"unexpected error; {res}; {params}");
		
		withdrawal = None;
		while withdrawal == None:
			time.sleep(0.15);
			withdrawal = self.getWithdrawalInfo(res["withdrawalId"]);
		
		return True, Decimal(withdrawal["amount"]);
	
	def getWithdrawalPrecision(self, _symbol):
		self.info(f"getWithdrawalPrecision({_symbol}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v1/withdrawals/quotas", params={"currency":symbol}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return Decimal("1.0") / 10**res["precision"];
		
	def getWithdrawalInfo(self, withdrawalid):
		self.info(f"getWithdrawalInfo({withdrawalid}) call");
		
		params = {
			"startAt":int(time.time()*1000)-60000
		};
		
		try:
			res = self.call(f"v1/withdrawals", params=params, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for withdrawal in res["items"]:
			if withdrawal["id"] == withdrawalid:
				return withdrawal;
		
		return None;
		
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
		
		precision_amount = self.precision_amount[symbol];
		precision_price = self.precision_price[symbol];
		
		# amount = Decimal(str(amount)).quantize(precision_amount);
		# price = Decimal("{0:f}".format(price)).quantize(precision_price);
		
		price = self._floor(price, precision_price);
		amount = self._floor(amount, precision_amount);
		
		params = {
			"clientOid":str(int(time.time()*1000)),
			"side":"buy" if amount > 0 else "sell",
			"symbol":symbol,
			"price":"{0:f}".format(price),
			"size":"{0:f}".format(abs(amount)),
			"timeInForce":order_type
		};
		
		try:
			res = self.call("v1/orders", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if "orderId" not in res:
			self.error(f"\tcall fail: order was not accepted by the engine; {params}");
			raise CallError(f"order was not accepted by the engine; {params}");
		
		order_id = res["orderId"];
		order_info = None;
		
		s = time.time();
		while order_info is None and time.time()-s < 3:
			time.sleep(0.25);
			try:
				order_info = self.getOrderInfo(order_id);
				
				if "isActive" in order_info and order_info["isActive"]:
					order_info = None;
			except:
				order_info = None;
			
		self.info(order_info);
		
		try: amount = Decimal(order_info["dealSize"]);
		except: amount = Decimal();
		
		if "fee" in order_info and "feeCurrency" in order_info and order_info["feeCurrency"] == token:
			amount -= Decimal(order_info["fee"]);
		
		return amount;
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		try:
			res = self.call(f"v1/orders/{orderid}", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def cancelOrder(self, orderid):
		self.info(f"cancelOrder({orderid}) call");
		
		try:
			res = self.call(f"v1/orders/{orderid}", _type="DELETE");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getPublicWSToken(self):
		self.info(f"getPublicWSToken() call");
		
		try:
			res = self.post("v1/bullet-public");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getPrivateWSToken(self):
		self.info(f"getPrivateWSToken() call");
		
		try:
			res = self.call("v1/bullet-private", _type="POST");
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
			self.ws.send(json.dumps({"id":id, "type":"subscribe", "topic":f"/spotMarket/level2Depth50:{symbol}", "response":True}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"id":id, "type":"subscribe", "topic":f"/market/ticker:{symbol}", "response":True}));
			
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
			self.ws.send(json.dumps({"id":id+1000, "type":"unsubscribe", "topic":f"/spotMarket/level2Depth50:{symbol}", "response":True}));
		else:
			self.ws.send(json.dumps({"id":id+1000, "type":"unsubscribe", "topic":f"/market/ticker:{symbol}", "response":True}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	# TODO: unused... remove? need to check kucoin WS
	# def onPong(self, message, ws_type="public"):
		# if self.flagPong[ws_type] is None:
			# self.info(f"received pong, but flagPong '{ws_type}' is not set");
			# return;
		
		# self.flagPong[ws_type]();
	
	def onNotification(self, message):
		channel = int(message["id"]);
		if channel < 1000:
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.info(f"[ERROR] failed to find local symbol for {_symbol}; can't handle subscription");
				return;
			
			self.info(f"handling subscription - {_symbol}, {channel}");
		
		else:
			channel -= 1000;
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.info(f"[ERROR] could not find local symbol for {_symbol}, can't handle unsubscription");
				return;
				
			self.info(f"handling unsubscription - {_symbol}, {channel}");
	
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
				
			self.removeChannelMapping(None, _symbol);
			self.info(f"\tremoved channel mapping for {_symbol}");
		
	
	def onTicker(self, message):
		topic_info = message["topic"].split("/");
		data_info = topic_info[-1];
		symbol = data_info.split(":")[-1];
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.info(f"[ERROR] failed to find general symbol for {symbol}; can't handle ticker update");
			return;
		
		if [_symbol, "ticker"] not in self.subscribed:
			self.info(f"[WARNING] could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			return;
		
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {symbol}");
			self.last_ticker_update[symbol] = time.time();
		
		self.ticker[symbol] = {"bid":Decimal(message["data"]["bestBid"]), "ask":Decimal(message["data"]["bestAsk"])};
	
	def onOrderBook(self, message):
		topic_info = message["topic"].split("/");
		data_info = topic_info[-1];
		symbol = data_info.split(":")[-1];
		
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
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in message["data"]["asks"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in message["data"]["bids"]};
		
		# self.info("[RECEIVED]", message);
		# self.info("[PROCESSED]", asks, "/", bids);
		
		# self.info(time.time()*1000 - int(message["data"]["timestamp"]));
		self.setOrderBook(symbol, asks, bids, int(message["data"]["timestamp"]));
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "type" not in message:
				self.info(f"invalid message, missing type: {message}");
				return;
			
			if message["type"] == "welcome":
				self.info("WebSocket welcome message received");
				return;
			
			if message["type"] == "pong":
				self.ws_info["public"]["last_pong"] = time.time();
				return
			
			if message["type"] == "ack":
				return self.onNotification(message);
			
			if message["type"] == "message" and message["subject"] == "trade.ticker":
				return self.onTicker(message);
			
			if message["type"] == "message" and message["subject"] == "level2":
				return self.onOrderBook(message);
			
			self.info("received unknown/unexpected message:", message);
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			# self.info(message);
			
			if "type" not in message:
				self.info(f"invalid message, missing type: {message}");
				return;
			
			if message["type"] == "welcome":
				self.info("WebSocket account welcome message received, subscribing to account balance stream");
				self.ws_account.send(json.dumps({"id":f"balance_{str(int(time.time()*1000))}", "type":"subscribe", "topic":"/account/balance", "privateChannel":True}));
				return;
			
			if message["type"] == "pong":
				self.ws_info["private"]["last_pong"] = time.time();
				return
			
			if message["type"] == "message" and message["subject"] == "account.balance":
				data = message["data"];
				wallet,event = data["relationEvent"].split(".");
				if event == "deposit":
					if wallet == "main":
						symbol = data["currency"];
						amount = Decimal(data["available"]);
						amount_change = Decimal(data["availableChange"]);
						
						self.wallet_main[symbol.upper()] = amount;
						self.info(f"Received deposit of {amount_change} {symbol} in main wallet, moving {amount} {symbol} to trade wallet");
						self.info(self.wallet_main);
						
						try:
							self.transferToWallet(symbol, amount, "main", "trade");
						except Exception as e:
							self.info(f"\ttransfer to trade wallet failed; {str(e)}");
						
					else:
						self.info(f"[INFO] unknown deposit event: {message}");
				
				elif event == "transfer":
					if wallet == "trade":
						symbol = data["currency"];
						amount = Decimal(data["available"]);
			
						self.wallets[symbol] = amount;
						self.info(f"Updated trade wallet balance for {symbol}, new balance: {self.wallets[symbol]}");
						self.info(self.wallets);
						try:
							self.updateWallet();
						except Exception as e:
							self.error(f"failed to update wallets, will try again; {str(e)}");

						if self.balanceCallback is not None:
							self.balanceCallback();

						if self.saveWalletBalanceCallback is not None:
							self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
						
						# to_delete = None;
						# for pair,trade_info in self.trade_queue.items():
							# try: token,quote = pair.split("-");
							# except: continue;
							
							# if symbol != token: continue;
							# if self.wallets[token] < trade_info[1]: continue;
							
							# local_pair = self.getLocalSymbol(pair);
							# if local_pair is None:
								# self.info(f"\t[ERROR] failed to find a local pair name for {pair}");
								# continue;
							
							# try:
								# self.sell(pair, trade_info[0], trade_info[1], "limit");
								# to_delete = pair;
							# except Exception as e:
								# self.info(f"\t[ERROR] failed to add a limit trade to sell {trade_info[1]} of {pair} @ {trade_info[0]}; reason: {str(e)}");
								# continue;
								
							# break;
							
						# if to_delete is not None and to_delete in self.trade_queue:
							# del self.trade_queue[to_delete];
					
					elif wallet == "main":
						symbol = data["currency"];
						amount = Decimal(data["available"]);
			
						self.wallet_main[symbol] = amount;
						self.info(f"Updated main wallet balance for {symbol}, new balance: {self.wallet_main[symbol]}");
						self.info(self.wallet_main);
						try:
							self.updateWallet();
						except Exception as e:
							self.error(f"failed to update wallets, will try again; {str(e)}");


					else:
						self.info(f"[INFO] unknown transfer event: {message}");
						
				elif event == "hold": # newly locked in order
					if wallet == "trade":
						symbol = data["currency"];
						amount = Decimal(data["available"]);
			
						self.wallets[symbol] = amount;
						self.info(f"Updated trade wallet balance for {symbol}, new balance: {self.wallets[symbol]}");
						self.info(self.wallets);
						
						if self.balanceCallback is not None:
							self.balanceCallback(self.wallets);
				
				elif event == "setted": # trade finished
					if wallet == "trade":
						symbol = data["currency"];
						amount = Decimal(data["available"]);
			
						self.wallets[symbol] = amount;
						self.info(f"Updated trade wallet balance for {symbol}, new balance: {self.wallets[symbol]}");
						self.info(self.wallets);
						try:
							self.updateWallet();
						except Exception as e:
							self.error(f"failed to update wallets, will try again; {str(e)}");
						
						if self.balanceCallback is not None:
							self.balanceCallback(self.wallets);
				
				else:
					self.warning(f"Unknown event; {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	
	## UTIL FUNCTIONS
	def getWalletAmount(self, _symbol, _type="trade"):
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try: return self.wallets[symbol.upper()] if _type=="trade" else self.wallet_main[symbol.upper()];
		except: return Decimal();