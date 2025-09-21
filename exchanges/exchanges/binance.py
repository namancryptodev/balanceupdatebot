import time, json, traceback;
import requests, websocket;
import hashlib, hmac;
import urllib.parse;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Binance(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="binance",
			url = "https://api.binance.com/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			update_delay = False,
			direct_deposit = True,
			logger=logger
		);
		
		# INTERNAL & EXCHANGE CLASS VARIABLES
		self.order_book_buffer_internal = {};
		
		self._startOrderBookThreads();
		
		self.lot_sizes, self.price_filters = self.getFilters();
		
		# if (self.key is not None and self.key != "") and (self.secret is not None and self.secret != ""):
			# try:
				# self.updateWallet();
			# except Exception as e:
				# self.info(f"failed to update wallets with current key/secret pair; {str(e)}");
		
		self.last_ws_refresh = 0;
	
	
	def startWS(self):
		if self.ws is not None:
			return False;
	
		self.ws = websocket.WebSocketApp("wss://stream.binance.com:9443/ws", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		return True;
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return False;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
	
		try:
			res = self.call("api/v3/userDataStream", type="POST", signed=False);
			listen_key = res["listenKey"];
		except CallError as ce:
			self.error(f"failed to create account socket, error: {str(ce)}");
			raise;
		except Exception as e:
			self.error(f"failed to create account socket, error: unknown error");
			raise;
		
		self.ws_account = websocket.WebSocketApp(f"wss://stream.binance.com:9443/ws/{listen_key}", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		self.last_ws_refresh = time.time();
		def refreshFun(self):
			while True:
				try:
					time.sleep(1);
					if time.time() - self.last_ws_refresh < 1500: continue;
					
					self.call("api/v3/userDataStream", type="POST", signed=False);
					self.last_ws_refresh = time.time();
				except Exception as e:
					self.error(f"refresh fun error; {str(e)};\r\n{traceback.format_exc()}");
		
		refresh_thread = Thread(target=refreshFun, args=(self,));
		refresh_thread.daemon = True;
		refresh_thread.start();
		
		return True;
	
	
	## API calls & signing
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.json());
	
	def call(self, path, params=None, type="GET", signed=True):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		type = type.upper();
		if params is None: params = {};
		if signed and "timestamp" not in params:
			params["timestamp"] = str(int(time.time()*1000));
		
		rawParams = urllib.parse.urlencode(params);
		if rawParams is None:
			raise BadRequestError("invalid params provided");
		
		if signed:
			signature = hmac.new(self.secret.encode("utf-8"), rawParams.encode("utf-8"), hashlib.sha256).hexdigest();
			
			if len(rawParams) > 0: rawParams += "&";
			rawParams += f"signature={signature}";
		
		if type == "GET":
			res = requests.get(self.url+path, params=rawParams, headers={"X-MBX-APIKEY":self.key.encode("utf-8")});
		elif type == "POST":
			res = requests.post(self.url+path, data=rawParams, headers={"X-MBX-APIKEY":self.key.encode("utf-8")});
		else:
			raise BadRequestError("invalid request type");
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("api/v3/exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = set();
		for symbol in res["symbols"]:
			currencies.add(symbol["baseAsset"]);
			currencies.add(symbol["quoteAsset"]);
		
		return list(currencies);
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("api/v3/ticker/price");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["symbol"] for x in res];
	
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("api/v3/exchangeInfo");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		lot_sizes = {};
		price_filters = {};
		for symbol in res["symbols"]:
			for filter in symbol["filters"]:
				if filter["filterType"] == "LOT_SIZE":
					lot_size = filter["stepSize"];
					lot_size = lot_size.rstrip('0').rstrip('.') if '.' in lot_size else lot_size;
					lot_sizes[symbol["symbol"]] = Decimal(lot_size);
					
				elif filter["filterType"] == "PRICE_FILTER":
					price_filter = filter["tickSize"];
					price_filter = price_filter.rstrip('0').rstrip('.') if '.' in price_filter else price_filter;
					price_filters[symbol["symbol"]] = Decimal(price_filter);
				
		return lot_sizes, price_filters;
	
	def getWithdrawalFees(self):
		self.info("getWithdrawalFees() call");
		
		try:
			res = self.call("sapi/v1/capital/config/getall", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		fees = {};
		for coin in res:
			symbol = coin["coin"].upper();
			
			if len(coin["networkList"]) == 1:
				fees[symbol] = Decimal(coin["networkList"][0]["withdrawFee"]);
				continue;
		
			for network in coin["networkList"]:
				if network["network"].upper() != symbol: continue;
				fees[symbol] = Decimal(network["withdrawFee"]);
				break;
			
			if symbol in fees: continue;
			for network in coin["networkList"]:
				if network["network"].upper() != "ETH": continue;
				fees[symbol] = Decimal(network["withdrawFee"]);
				break;
			
			if symbol in fees: continue;
			for network in coin["networkList"]:
				if network["network"].upper() != "TRX": continue;
				fees[symbol] = Decimal(network["withdrawFee"]);
				break;
			
			if symbol in fees: continue;
			for network in coin["networkList"]:
				if network["network"].upper() != "BNB": continue;
				fees[symbol] = Decimal(network["withdrawFee"]);
				break;
		
		return fees;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("sapi/v1/capital/config/getall", type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["coin"].upper():(Decimal(x["free"])+Decimal(x["locked"])) for x in res if (Decimal(x["free"])+Decimal(x["locked"])) > 0.0};
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("sapi/v1/capital/deposit/address", params={"coin":symbol, "network":"TRX"}, type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res["address"];
	
	def generateDepositAddress(self, symbol):
		self.info(f"generateDepositAddress({symbol}) call");
		
		return self.getDepositAddress(symbol);
		
	def getOrderBookAPI(self, _symbol, depth=1000):
		self.info(f"getOrderBookAPI({_symbol}, {depth}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			raise ValueError(f"unknown symbol {_symbol}");
		
		try:
			res = self.get("api/v3/depth", {"symbol":symbol, "limit":depth});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			"lastUpdateId":res["lastUpdateId"],
			"bids":{Decimal(x[0]):Decimal(x[1]) for x in res["bids"]},
			"asks":{Decimal(x[0]):Decimal(x[1]) for x in res["asks"]}
		};
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"coin":symbol,
			"address":address,
			"amount":str(amount),
			"network":"TRX"
		}
		
		try:
			res = self.call("sapi/v1/capital/withdraw/apply", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		withdrawal_info = self.getWithdrawalInfo(_symbol, res);
		success = withdrawal_info["status"] not in [0, 1, 3, 5];
		
		self.info(withdrawal_info);
		
		self.withdrawal_fees = self.getWithdrawalFees();
		try: fee = self.withdrawal_fees[symbol];
		except: fee = Decimal();
		
		return success, amount-fee;
	
	def getWithdrawalInfo(self, _symbol, withdrawal_id):
		self.info(f"getWithdrawalInfo({_symbol}, {withdrawal_id}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"coin":symbol
			# "withdrawOrderId":withdrawal_id
		};
		
		try:
			res = self.call("sapi/v1/capital/withdraw/history", params=params, type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
		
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
		
		# TODO: maybe do this for price filters as well (like in other exchanges?) instead of this
		if symbol not in self.lot_sizes:
			self.error(f"\tcall fail: unknown lot size for symbol {symbol}");
			raise KeyError(f"unknown lot size for symbol {symbol}");
			
		try:
			lot_size = self.lot_sizes[symbol];
			price_filter = self.price_filters[symbol];
		except:
			self.error(f"\tcall fail: no lot size or price filter for symbol {symbol}");
			raise KeyError(f"\tcall fail: no lot size or price filter for symbol {symbol}");
		
		# amount = Decimal(str(amount)).quantize(lot_size);
		# price = Decimal("{0:f}".format(price)).quantize(price_filter);
		
		price = self._floor(price, price_filter);
		amount = self._floor(amount, lot_size);
		
		params = {
			"type":"LIMIT",
			"symbol":symbol,
			"price":"{0:f}".format(price),
			"quantity":"{0:f}".format(abs(amount)),
			"side":"BUY" if amount > 0 else "SELL",
			"timeInForce":order_type
		}
		
		try:
			res = self.call("api/v3/order", params=params, type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		try:
			amount = sum([Decimal(x["qty"]) - (Decimal(x["commission"]) if x["commissionAsset"] == token else Decimal()) for x in res["fills"]]);
		except:
			amount = Decimal();
		
		return amount;
		
	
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
		
		id = None;
		i = 0;
		while id is None:
			if i not in self.channel_mapping: id = i;
			i += 1;
			
		self.addChannelMapping(id, _symbol);
		
		if type == "orderbook":
			self.removeOrderBook(symbol);
			if symbol in self.order_book_buffer_internal: del self.order_book_buffer_internal[symbol];
			
			self.subscribed.append([_symbol, "orderbook"]);
			self.ws.send(json.dumps({"method":"SUBSCRIBE", "params":[f"{symbol.lower()}@depth@1000ms"], "id":id}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"method":"SUBSCRIBE", "params":[f"{symbol.lower()}@ticker"], "id":id}));
			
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
		self.ws.send(json.dumps({"method":"UNSUBSCRIBE", "id":id+1000, "params":[f"{symbol.lower()}@depth@1000ms"] if type == "orderbook" else [f"{symbol.lower()}@ticker"]}));
				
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
	
	
	## WEBSOCKET CALLBACKS
	def onNotification(self, message):
		channel = int(message["id"]);
		
		if channel < 1000: # we just subscribed
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"failed to find local symbol for {_symbol}; can't properly handle subscription");
				return;
				
			self.info(f"handling subscription - {_symbol}, {channel}");
			
			if _symbol in self.tickers:
				return;
		
			try:
				ob = self.getOrderBookAPI(_symbol);
				self.setOrderBook(_symbol, ob["asks"], ob["bids"], custom_data={"lastUpdateId":ob["lastUpdateId"]});
			except Exception as e:
				raise Exception(f"[Binance] failed to get orderbook: {str(e)}");
		
		else: # we just unsubscribed
			channel -= 1000;
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"could not find local symbol for {_symbol}, can't handle unsubscription");
				return;
			
			self.info(f"handling unsubscription - {_symbol}, {channel}");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			if symbol in self.order_book_buffer_internal:
				del self.order_book_buffer_internal[symbol];
				self.info(f"\tremoved {symbol} from orderbook buffer");
			
			self.removeChannelMapping(None, _symbol);
			self.info(f"\tremoved channel mapping for {_symbol}");
	
	def onTicker(self, message):
		symbol = message["s"];
		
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
		
		self.ticker[symbol] = {"bid":Decimal(message["b"]), "ask":Decimal(message["a"])}
	
	def onOrderBook(self, message):
		symbol = message["s"];
		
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
		
		if symbol not in self.order_book:
			self.info(f"buffering orderbook values for {symbol}");
			
			if symbol not in self.order_book_buffer_internal:
				self.order_book_buffer_internal[symbol] = [];
			
			self.order_book_buffer_internal[symbol].append(message);
			return;
	
		ob = self.order_book[symbol];
		if symbol in self.order_book_buffer_internal:
			self.info(f"handling orderbook buffer for {symbol}");
			
			self.order_book_buffer_internal[symbol] = sorted(self.order_book_buffer_internal[symbol], key=lambda x: x["u"]);
			
			for order in self.order_book_buffer_internal[symbol]:
				if order["u"] <= ob["lastUpdateId"]:
					continue;
				
				if "u" not in ob:
					if not (order["U"] <= ob["lastUpdateId"]+1 and order["u"] >= ob["lastUpdateId"]+1):
						self.error(f"INITIAL SYNC ERROR");
						
						ob = self.getOrderBookAPI(_symbol);
						self.setOrderBook(_symbol, ob["asks"], ob["bids"], custom_data={"lastUpdateId":ob["lastUpdateId"]});
						return;
					
					asks = {Decimal(x[0]):Decimal(x[1]) for x in order["a"]};
					bids = {Decimal(x[0]):Decimal(x[1]) for x in order["b"]};
					
					self.updateOrderBook(symbol, asks, bids, order["E"]);
					ob["u"] = order["u"];
					continue;
				
				if order["U"] != ob["u"]+1:
					self.error(f"BUFFER SYNC ERROR");
					return;
				
				asks = {Decimal(x[0]):Decimal(x[1]) for x in order["a"]};
				bids = {Decimal(x[0]):Decimal(x[1]) for x in order["b"]};
				
				self.updateOrderBook(symbol, asks, bids, order["E"]);
				ob["u"] = order["u"];
			
			del self.order_book_buffer_internal[symbol];
		
		if "u" not in ob:
			if message["u"] <= ob["lastUpdateId"]:
				return;
			
			if not (message["U"] <= ob["lastUpdateId"]+1 and message["u"] >= ob["lastUpdateId"]+1):
				self.error(f"INITIAL SYNC ERROR [2]; {message['U']}, {message['u']}, {ob['lastUpdateId']}");
				
				ob = self.getOrderBookAPI(_symbol);
				self.setOrderBook(_symbol, ob["asks"], ob["bids"], custom_data={"lastUpdateId":ob["lastUpdateId"]});
				return;
			
			asks = {Decimal(x[0]):Decimal(x[1]) for x in message["a"]};
			bids = {Decimal(x[0]):Decimal(x[1]) for x in message["b"]};
			
			self.updateOrderBook(symbol, asks, bids, message["E"]);
			ob["u"] = message["u"];
			return;
		
		if message["U"] != ob["u"]+1:
			self.error(f"received invalid U for {symbol}; received: {message['U']}, last: {ob['u']}");
			return;
		
		asks = {Decimal(x[0]):Decimal(x[1]) for x in message["a"]};
		bids = {Decimal(x[0]):Decimal(x[1]) for x in message["b"]};
		
		self.updateOrderBook(symbol, asks, bids, message["E"]);
		ob["u"] = message["u"];
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			if "id" in message:
				message["id"] = int(message["id"]);
			
			if "result" in message and message["result"] is None:
				return self.onNotification(message);
			
			elif "result" in message:
				return self.info(f"[UNKNOWN WEBSOCKET MESSAGE] {message}");
			
			if "s" not in message:
				return self.error(f"unexpected message: {message}");
			
			if message["e"] == "24hrTicker":
				return self.onTicker(message);
			
			if message["e"] == "depthUpdate": # handle orderbook update
				return self.onOrderBook(message);
			
			self.info(f"[INFO] unexpected/unknown message: {message}");
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, message):
		for data in message["B"]:
			symbol = data["a"];
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol.upper();
			
			self.wallets[symbol] = Decimal(data["f"])+Decimal(data["l"]);
			self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		
		self.info(self.wallets);

		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			time.sleep(1)
			
			if message["e"] != "outboundAccountPosition": # skip non balance update message
				return;
			elif message["e"] == "balanceUpdate": # update wallet balance update message
				return self.onBalanceUpdate(message);
			return self.onBalanceUpdate(message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");