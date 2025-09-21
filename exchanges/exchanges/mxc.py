import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import urllib.parse
import random;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Mxc(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			
   			exchange_name ="mxc",
      		url = "https://api.mexc.com/api/v3/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self._startOrderBookThreads();
		
		self.ws_ids = {};
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://wbs.mexc.com/ws", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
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
		
		try:
			data = res.json();
			if res.status_code == 200:
				return data;
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		try:
			data = res.json();
			if res.status_code == 200:
				return data;
		except:
			pass;
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if params is None: params = {};
		params["timestamp"] = int(time.time()*1000);
		
		rawParams = urllib.parse.urlencode(params);
		signed = hmac.new(self.secret.encode("utf-8"), rawParams.encode("utf-8"), hashlib.sha256).hexdigest();
		params["signature"] = signed;
		
		headers = {
			"X-MEXC-APIKEY":self.key,
			"Content-Type":"application/json"
		};
		
		if _type == "GET":
			res = requests.get(self.url+path, params=params, headers=headers);
			
		elif _type == "POST":
			res = requests.post(self.url+path, params=params, headers=headers);
			
		elif _type == "DELETE":
			res = requests.delete(self.url+path, params=params, headers=headers);
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200:
			return data;
		
		raise ERROR_MAPPING[res.status_code](data);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["baseAsset"] for x in res["symbols"]];
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("defaultSymbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["data"];
	
	# def getFilters(self):
		# self.info("getFilters() call");
		
		# try:
			# res = self.get("products");
		# except CallError as ce:
			# self.error(f"\tcall fail: {str(ce)}");
			# raise;
		
		# precision_amount = {};
		# precision_price = {}
		
		# for x in res:
			# precision_amount[x["symbol"]] = Decimal(x["lotSize"]);
			# precision_price[x["symbol"]] = Decimal(x["tickSize"]);
		
		# return precision_amount, precision_price;
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("ticker/24hr");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"]: {
				"last":Decimal(x["lastPrice"]),
				"ask":Decimal(x["askPrice"] or 0),
				"bid":Decimal(x["bidPrice"] or 0),
				"volume":Decimal(x["quoteVolume"])
			}
			for x in res};
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("account", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["asset"]:(Decimal(x["free"])+Decimal(x["locked"])) for x in res["balances"]};
		
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("capital/deposit/address", params={"coin":symbol}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res:
			if address["network"] == "ERC20" or address["network"] == symbol:
				return address["address"];
		
		return res[0]["address"];
	
	def generateDepositAddress(self, _symbol, network="ERC20"): # TODO: requires network to generate specific address
		raise NotImplementedError(f"generateDepositAddress() is not implemented");
		
		self.info(f"generateDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("capital/deposit/address", params={"coin":symbol}, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for address in res:
			if address["network"] == "ERC20" or address["network"] == symbol:
				return address["address"];
		
		return res[0]["address"];
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		
		raise NotImplementedError(f"Withdraw function is not currently implemented for MXC");
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "LIMIT";
		elif type == "fok":
			order_type = "FILL_OR_KILL";
		elif type == "ioc":
			order_type = "IMMEDIATE_OR_CANCEL";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		# if symbol not in self.precision_amount:
			# self.error(f"\tcall fail: invalid amount precision for {_symbol}");
			# raise KeyError(f"invalid amount precision for {_symbol}");
		
		# if symbol not in self.precision_price:
			# self.error(f"\tcall fail: invalid price precision for {_symbol}");
			# raise KeyError(f"invalid price precision for {_symbol}");
		
		# amount = Decimal(str(amount)).quantize(self.precision_amount[symbol]);
		# price = Decimal("{0:f}".format(price)).quantize(self.precision_price[symbol]);
		
		params = {
			"symbol":symbol,
			"side":"BUY" if amount > 0 else "SELL",
			"type":order_type,
			"quantity":"{0:f}".format(round(abs(amount), 16)),
			"price":"{0:f}".format(round(price, 16))
		};
		
		try:
			res = self.call("order", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		self.info(res);
		
		order_id = res["orderId"];
		order_info = None;
		start = time.time();
		while order_info is None and time.time()-start < 2.5:
			time.sleep(0.35);
			try:
				order_info = self.getOrderInfo(_symbol, order_id);
				self.info(order_info);
				
				if "status" in order_info and order_info["status"] == "NEW":
					order_info = None;
				
			except Exception as e:
				order_info = None;
				self.error(str(e));
				self.error(traceback.format_exc());
			
			self.info(order_info);
		
		self._traded = True;
		try: return Decimal(order_info["executedQty"]);
		except: return Decimal();
	
	def getOrderInfo(self, _symbol, orderid):
		self.info(f"getOrderInfo({_symbol}, {orderid}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		try:
			res = self.call("order", params={"orderId":str(orderid), "symbol":symbol}, _type="GET");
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
			
		id = random.randint(1, 1000000);
		name = f"{type}-sub_{_symbol}";
		self.ws_ids[id] = name;
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			self.subscribed.append([_symbol, "orderbook"]);
			
			self.ws.send(json.dumps({"method":"SUBSCRIPTION", "id":id, "params":[f"spot@public.limit.depth.v3.api@{symbol}@20"]}));
			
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
			
		id = random.randint(1, 1000000);
		name = f"{type}-unsub_{_symbol}";
		self.ws_ids[id] = name;
		
		if type == "orderbook":
			self.ws.send(json.dumps({"method":"UNSUBSCRIPTION", "id":id, "params":[f"spot@public.limit.depth.v3.api@{symbol}@20"]}));
				
		if type == "ticker" and symbol in self.ticker:
			del self.ticker[symbol];
			self.info(f"\tremoved {symbol} from ticker data");
		
		if type == "orderbook" and symbol in self.order_book:
			self.removeOrderBook(symbol);
			self.info(f"\tremoved {symbol} from orderbook");
		
		self.subscribed.remove(subscribe_data);
		return True;
	
	
	## WEBSOCKET CALLBACKS
	def onOrderBook(self, _symbol, data, timestamp):
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise ValueError(f"Invalid general symbol {_symbol}");
		
		bids = {Decimal(x["p"]):Decimal(x["v"]) for x in data["bids"]};
		asks = {Decimal(x["p"]):Decimal(x["v"]) for x in data["asks"]};
		
		self.setOrderBook(_symbol, asks, bids, update_time=timestamp);
			
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			if "id" in message:
				message_type = self.ws_ids.get(int(message["id"]), None);
				if message_type is None:
					self.warning(f"WS message with unknown ID received; {message}");
					return;
				
				if "orderbook-sub" in message_type:
					parts = message_type.split("_");
					_symbol = parts[1];
					self.info(f"Successfully subscribed to '{_symbol}' orderbook");
					return;
				
				if "orderbook-unsub" in message_type:
					parts = message_type.split("_");
					_symbol = parts[1];
					self.info(f"Successfully unsubscribed from '{_symbol}' orderbook");
					return;
				
				if "ticker-sub" in message_type:
					# parts = message_type.split("_");
					# _symbol = parts[1];
					# self.info(f"Successfully subscribed to '{_symbol}' ticker");
					return;
				
				if "ticker-unsub" in message_type:
					# parts = message_type.split("_");
					# _symbol = parts[1];
					# self.info(f"Successfully unsubscribed from '{_symbol}' ticker");
					return;
			
			if "c" in message:
				if "spot@public.limit.depth.v3.api" in message["c"]:
					symbol = message["s"];
					return self.onOrderBook(self.getGeneralSymbol(symbol), message["d"], message["t"]);
					
			self.warning(f"Unexpected WS message received; {message}");
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");
	
	def onMessageAccount(self, message): # MXC currently doesn't have balance updates via WS
		try:
			message = json.loads(message);
			
		except Exception as e:
			self.info(f"[ERROR] {traceback.format_exc()}");