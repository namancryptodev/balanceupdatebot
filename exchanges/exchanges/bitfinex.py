import time, json, traceback;
import requests, websocket;
import hashlib, hmac;

from threading import Thread;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Bitfinex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
            exchange_name ="bitfinex",
			url = "https://api-pub.bitfinex.com/v2/",
			url_auth = "https://api.bitfinex.com/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self._startOrderBookThreads();
	
	def startWS(self):
		if self.ws is not None:
			return False;
	
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://api-pub.bitfinex.com/ws/2", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		return True;
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return False;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account = websocket.WebSocketApp("wss://api.bitfinex.com/ws/2", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		return True;
	
	
	## API calls & signing
	def generateHeaders(self, path, body):
		nonce = str(int(time.time()*1000));
		toSign = f"/api/{path}{nonce}{json.dumps(body)}";
		signature = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha384).hexdigest();
		
		return {"bfx-nonce":str(nonce), "bfx-apikey":self.key, "bfx-signature":signature, "content-type":"application/json"};
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def call(self, path, params=None):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		if params is None: params = {};
		headers = self.generateHeaders(path, params);
		
		res = requests.post(self.url_auth+path, data=json.dumps(params), headers=headers);
		if res.status_code == 200:
			return res.json();
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("conf/pub:list:currency");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		currencies = res[0];
		if "UST" in currencies:
			currencies.remove("UST");
			currencies.append("USDT");
			
		return currencies;
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("conf/pub:list:pair:exchange");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[0];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("tickers?symbols=ALL");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x[0][1:].replace("UST", "USDT"): {
				"last":Decimal(str(x[7])),
				"ask":Decimal(str(x[3]) or 0),
				"bid":Decimal(str(x[1]) or 0),
				"volume":Decimal(str(x[8]))*Decimal(str(x[7]))
			}
		for x in res}
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("v2/auth/r/wallets");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		wallets = {wallet[1]:round(Decimal(str(wallet[2])), 8) for wallet in res if wallet[0] == "exchange"};
		if "UST" in wallets:
			wallets["USDT"] = wallets["UST"];
			del wallets["UST"];
		
		return wallets;
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v2/auth/w/deposit/address", params={"wallet":"exchange", "method":symbol.upper()});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[4][4];
	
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
			"wallet":"exchange",
			"method":self.getWithdrawalMethod(symbol).lower(),
			"address":address,
			"amount":str(amount)
		}
		
		try:
			res = self.call("v2/auth/w/withdraw", params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if res[4][0] == 0: # failed to withdraw, try again, but deduct withdrawal fee
			fee = Decimal(str(res[4][8]));
			
			self.info("failed to withdraw, fee:", fee, "new amount:", amount-fee);
			
			params["amount"] = str(amount-fee);
			try:
				res = self.call("v2/auth/w/withdraw", params);
			except CallError as ce:
				self.error(f"\tcall fail: {str(ce)}");
				raise;
		
		success = res[4][0] != 0;
		if not success:
			raise Exception(res[7]);
		
		return True, Decimal(str(res[4][5]));
	
	def getWithdrawalMethod(self, symbol):
		self.info(f"getWithdrawalMethod({symbol}) call");
		
		if symbol == "USDT" or symbol == "UST":
			return "tetheruse";
		
		try:
			res = self.get("conf/pub:map:tx:method");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		for x in res[0]:
			if symbol in x[1]:
				return x[0];
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "EXCHANGE LIMIT";
		elif type == "fok":
			order_type = "EXCHANGE FOK";
		elif type == "ioc":
			order_type = "EXCHANGE IOC";
			
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		amount = Decimal(str(amount));
		params = {
			"type":order_type,
			"symbol":symbol,
			"price":"{0:f}".format(price),
			"amount":str(amount)
		}
		
		try:
			res = self.call("v2/auth/w/order/submit", params);
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		time.sleep(0.5); # a little sleep to make sure the order is reflected on the server
		
		self.info(res);
		orderid = res[4][0][0];
		trades = self.getOrderTrades(_symbol, orderid);
		self.info(trades);
		
		# i = 0;
		# while len(trades) == 0 and i < 100:
			# time.sleep(0.5);
			# trades = self.getOrderTrades(_symbol, orderid);
			# i += 1;
		
		if len(trades) > 0:
			if type == "fok":
				original_amount = abs(Decimal(str(res[4][0][7])));
				amount = sum([abs(Decimal(str(x[4]))) for x in trades]);
				while amount != original_amount: # TODO: you sure?
					time.sleep(0.1);
					trades = self.getOrderTrades(_symbol, orderid);
					amount = sum([abs(Decimal(str(x[4]))) for x in trades]);
				
			else:
				amount = sum([abs(Decimal(str(x[4]))) for x in trades]);
				
			amount -= sum([abs(Decimal(str(x[9]))) for x in trades if x[10] == token]); # fees
		else:
			amount = Decimal();
		
		return amount;
	
	def getOrderTrades(self, _symbol, order_id):
		self.info(f"getOrderTrades({_symbol}, {order_id}) call");
		
		symbol = self.getLocalSymbol(_symbol)
		if symbol is None:
			self.info(f"\tunknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		try:
			res = self.call(f"v2/auth/r/order/{symbol}:{order_id}/trades");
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
			self.ws.send(json.dumps({"event":"subscribe", "channel":"book", "symbol":symbol, "prec":"P0", "len":"100"}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"event":"subscribe", "channel":"ticker", "symbol":symbol}));
			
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
		self.ws.send(json.dumps({"event":"unsubscribe", "chanId":id}));
		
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
		
		nonce = int(time.time()*1000);
		toSign = f"AUTH{nonce}";
		signature = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha384).hexdigest();
		
		payload = {
			"apiKey":self.key,
			"authSig":signature,
			"authNonce":nonce,
			"authPayload":toSign,
			"event":"auth",
			"filter":["wallet"]
		}
		
		r = self.ws_account.send(json.dumps(payload));
	
	def onNotification(self, message):
		if message["event"] == "subscribed":
			symbol = message["symbol"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle subscription");
				return;
			
			channel = int(message["chanId"]);
			self.addChannelMapping(channel, _symbol);
			
			self.info(f"handling subscription - {_symbol}, {channel}");
		
		elif message["event"] == "unsubscribed":
			channel = int(message["chanId"])
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"\tfailed to find local symbol for {_symbol}; can't handle unsubscription");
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
			
		elif message["event"] == "error" and message["msg"] == "symbol: invalid":
			self.error(f"invalid pair {message['pair']}");
	
	def onTicker(self, message, symbol, _symbol):
		if [_symbol, "ticker"] not in self.subscribed:
			self.warning(f"could not find {[_symbol, 'ticker']} in subscribed list; skipping update");
			
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			return;
			
		if symbol not in self.last_ticker_update or time.time() - self.last_ticker_update[symbol] > self.log_update_delay:
			self.info(f"onTicker() callback for {symbol}");
			self.last_ticker_update[symbol] = time.time();
			
		self.ticker[symbol] = {"bid":Decimal(str(message[1][0])), "ask":Decimal(str(message[1][2]))};
	
	def onOrderBook(self, message, symbol, _symbol):
		if [_symbol, "orderbook"] not in self.subscribed:
			self.warning(f"could not find {[_symbol, 'orderbook']} in subscribed list; skipping update");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			return;
		
		# first order book info
		if symbol not in self.order_book:
			asks = {Decimal(str(x[0])):Decimal(str(abs(x[2]))) for x in message[1] if x[2] < 0};
			bids = {Decimal(str(x[0])):Decimal(str(abs(x[2]))) for x in message[1] if x[2] > 0};
			
			self.setOrderBook(symbol, asks, bids);
			return;
		
		if symbol not in self.last_ob_update or time.time() - self.last_ob_update[symbol] > self.log_update_delay:
			self.info(f"onOrderBook() callback for {_symbol}");
			self.last_ob_update[symbol] = time.time();
		
		is_bid = message[1][2] > 0;
		update_price = Decimal(str(message[1][0]));
		update_amount = Decimal(str(abs(message[1][2]))) if message[1][1] != 0 else Decimal();
		update = {update_price:update_amount};
		
		self.updateOrderBook(symbol, update if not is_bid else {}, update if is_bid else {});
	
	def onMessage(self, message):
		try:
			message = json.loads(message);
			
			# this is an information message
			if type(message) == dict:
				return self.onNotification(message);
				
			if type(message[1]) == str:
				if message[1] != "hb": self.warning(f"unknown websocket update: {message}");
				return;
			
			_symbol = self.getSymbol(message[0]);
			if _symbol is None:
				self.error(f"failed to find symbol mapping for channel {message[0]}; can't update ticker/orderbook");
				return;
			
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"failed to find local symbol for {_symbol}; can't update ticker/orderbook");
				return;
			
			if _symbol in self.tickers:
				return self.onTicker(message, symbol, _symbol);
			
			return self.onOrderBook(message, symbol, _symbol);
		
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, message):
		data = message[2];
		if data[1] == "UST": data[1] = "USDT";
		
		if data[4] is None: # skip wallet update because it does not contain 'available' field
			return;
		
		symbol = data[1].upper();
		
		if data[0] != "exchange":
			self.info(f"we received wallet update for '{symbol}', but update was not for 'exchange' wallet, but for '{data[0]}', skipping...");
			return;
		
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None: _symbol = symbol;
		
		new_amount = round(Decimal(str(data[4])), 8);
		old_amount = self.wallets.get(symbol, Decimal());
		if new_amount == old_amount:
			return;
		
		self.wallets[symbol] = new_amount;
		self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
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
		
		if self.balanceCallback is not None:
			self.balanceCallback();
	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			
			if type(message) == dict:
				return;
			
			if message[1] == "hb": # heartbeat update, skip
				return;
			
			if message[1] == "ws": # wallet snapshot, skip
				return;
			
			if message[1] != "wu":
				self.info(f"unknown account update; {message}");
				return;
			
			return self.onBalanceUpdate(message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");