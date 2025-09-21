import time, json, traceback;
import requests, websocket;
import hashlib, hmac, base64;
import urllib.parse;

from threading import Thread;
from datetime import datetime;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Okex(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			
	        exchange_name ="okex",
    		url = "https://www.okx.com/api/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			direct_deposit = True,
			logger=logger
		);
		
		self.passphrase = info.get("pass", "");
		self.passphrase_trade = info.get("pass_trade", "");
		
		try:
			if self.key != "" and self.secret != "":
				self.transferAllMainToTrade();
		except Exception as e:
			self.warning(f"Failed to transfer coins from main to trade wallet on init; {str(e)}");
		
		self._startOrderBookThreads();
		
	def _pingFun(self, ws):
		last_ping = time.time();
		while self.running:
			time.sleep(1);
			
			if time.time()-last_ping < 20:
				continue;
			
			try:
				ws.send("ping");
				last_ping = time.time();
			except:
				last_ping += 3 # send again in 3 sec
	
	def startWS(self):
		if self.ws is not None:
			return False;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://ws.okx.com:8443/ws/v5/public", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return False;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
	
		self.ws_account = websocket.WebSocketApp("wss://ws.okx.com:8443/ws/v5/private", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		ping_thread = Thread(target=self._pingFun, args=(self.ws_account,));
		ping_thread.daemon = True;
		ping_thread.start();
	
	
	## API calls & signing
	def generateHeaders(self, path, params, _type):
		_type = _type.lower();
		
		timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z";
		toSign = timestamp + _type.upper() + "/api/" + path;
		
		if len(params) > 0:
			if _type == "get":
				toSign += "?" + urllib.parse.urlencode(params);
			else:
				toSign += json.dumps(params);
		
		signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signed64 = base64.b64encode(signed);
		
		passphrase_signed = hmac.new(self.secret.encode("utf-8"), self.passphrase.encode("utf-8"), hashlib.sha256).digest();
		passphrase_signed64 = base64.b64encode(passphrase_signed);
		
		headers = {
			"OK-ACCESS-KEY":self.key,
			"OK-ACCESS-SIGN":signed64,
			"OK-ACCESS-TIMESTAMP":timestamp,
			"OK-ACCESS-PASSPHRASE":self.passphrase
		};
		
		if _type.lower() == "post" and len(params) > 0:
			headers["Content-Type"] = "application/json";
		
		return headers;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		data = res.json();
		if res.status_code == 200 and data["code"] == "0":
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	def post(self, path, params=None):
		res = requests.post(self.url+path, data=params);
		
		data = res.json();
		if res.status_code == 200 and data["code"] == "0":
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
		
		else:
			raise BadRequestError("invalid request type");
		
		data = res.json();
		if res.status_code == 200 and data["code"] == "0":
			return data["data"];
		
		raise ERROR_MAPPING[res.status_code](data);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
		
		try:
			res = self.get("v5/public/instruments", params={"instType":"SPOT"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		base_ccy = {x["baseCcy"] for x in res};
		quote_ccy = {x["quoteCcy"] for x in res};
		
		return list(base_ccy | quote_ccy);
	
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("v5/public/instruments", params={"instType":"SPOT"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["instId"] for x in res];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("v5/market/tickers", params={"instType":"SPOT"});
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["instId"].replace("-", ""): {
				"last":Decimal(x["last"]),
				"ask":Decimal(x["askPx"] or 0),
				"bid":Decimal(x["bidPx"] or 0),
				"volume":Decimal(x["volCcy24h"])
			}
			for x in res};
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call("v5/account/balance", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["ccy"]:Decimal(x["cashBal"]) for x in res[0]["details"] if Decimal(x["cashBal"]) > 0};
	
	def getAssets(self):
		self.info("getAssets() call");
		
		try:
			res = self.call("v5/asset/balances", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["ccy"]:Decimal(x["availBal"]) for x in res if Decimal(x["availBal"]) > 0};
	
	def transferToWallet(self, _symbol, amount, _from, to):
		self.info(f"transferToWallet({_symbol}, {amount}, {_from}, {to}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		mapping = {
			"spot":"18",
			"funding":"6"
		};
		
		_from = _from.lower();
		if _from not in mapping:
			self.error(f"\tinvalid 'from' account specified: '{_from}'");
			raise CallError(f"invalid 'from' account specified: '{_from}'");
			
		to = to.lower();
		if to not in mapping:
			self.error(f"\tinvalid 'to' account specified: '{to}'");
			raise CallError(f"invalid 'to' account specified: '{to}'");
		
		params = {
			"ccy":symbol,
			"from":mapping[_from],
			"to":mapping[to],
			"amt":str(amount)
		};
		
		try:
			res = self.call("v5/asset/transfer", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return amount;
	
	def transferAllMainToTrade(self):
		self.info("transferAllMainToTrade() call");
		
		assets = self.getAssets();
		
		for token,amount in assets.items():
			try:
				res = self.transferToWallet(token, amount, "funding", "spot");
				self.info(f"\ttransferred {res} of '{token}' from 'funding' to 'spot' wallet");
			except CallError as ce:
				self.error(f"\tfailed to transfer {amount} of '{token}' from 'funding' to 'spot' wallet: {str(ce)}");
				self.error(traceback.format_exc());
			except Exception as e:
				self.error(f"\t[UNKNOWN ERROR] failed to transfer {amount} of '{token}' from 'funding' to 'spot' wallet: {str(e)}");
				self.error(traceback.format_exc());
				
			# to try and prevent "request too frequent error"
			# we should be able to transfer between wallets 6 times per second
			# but it always fails if we try to do so more than once per second
			time.sleep(1.05);
		
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v5/asset/deposit-address", params={"ccy":symbol}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if len(res) == 0:
			self.info(f"No deposit address found for {symbol}");
			raise NoDepositAddressError(f"No deposit address found for {symbol}");
		
		for address in res:
			if address["to"] == "6" or address["to"] == "18":
				return address["addr"];
		
		self.info(f"No deposit address found for {symbol}");
		raise NoDepositAddressError(f"No deposit address found for {symbol}");
	
	def generateDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		raise GenerateDepositAddressError(f"Okex does not support API address generation; please visit website to generate deposit address for {symbol}");
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		fees = self.getWithdrawalFees();
		if symbol not in fees:
			self.info(f"\tcould not find withdrawal fee for {symbol}");
			raise CallError(f"Could not find withdrawal fee for {symbol}");
		
		res = self.transferToWallet(symbol, amount, "spot", "funding");
		self.info(f"\ttransferred {res} of '{symbol}' from 'spot' to 'funding' wallet");
		
		amount = Decimal(str(amount));
		fee = Decimal(fees[symbol][0]);
		amount -= fee;
		
		params = {
			"ccy":symbol,
			"dest":"4",
			"toAddr":address,
			"amt":str(amount),
			"pwd":self.passphrase_trade,
			"fee":str(fee)
		};
		
		try:
			res = self.call("v5/asset/withdrawal", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if len(res) == 0:
			self.error(f"\tcall fail: withdrawal failed; unknown error; check that the withdrawal address is verified and trade password is correct");
			raise CallError(f"Withdrawal failed; unknown error; check that the withdrawal address is verified and trade password is correct");
		
		amount = Decimal();
		for withdrawal in res:
			amount += Decimal(withdrawal["amt"]);
		
		return True, amount;
	
	def getWithdrawalFees(self):
		self.info(f"getWithdrawalFees() call");
		
		try:
			res = self.call("v5/asset/currencies", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["ccy"]:[Decimal(x["minFee"]), Decimal(x["maxFee"])] for x in res};
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		token,quote = _symbol.split("-");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "limit";
		elif type == "fok":
			order_type = "fok";
		elif type == "ioc":
			order_type = "ioc";
		
		if order_type is None:
			self.error(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"instId":symbol,
			"tdMode":"cash",
			"side":"buy" if amount > 0 else "sell",
			"ordType":order_type,
			"sz":"{0:f}".format(abs(amount)),
			"px":"{0:f}".format(price)
		};
		
		try:
			res = self.call("v5/trade/order", params=params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		if len(res) == 0:
			self.error(f"\tcall fail: no order ID retrieved by the order endpoint: {res}");
			raise CallError(f"No order ID retrieved by the order endpoint: {res}");
		
		if len(res) > 1:
			self.warning(f"\tAPI order endpoint has retrieved more than 1 order: {res}");
		
		order_id = res[0]["ordId"];
		time.sleep(0.5);
		
		order_info = self.getOrderInfo(_symbol, order_id);
		self.info(order_info);
		
		if len(order_info) > 1:
			self.warning(f"\tAPI order_info endpoint has retrieved more than 1 order information: {order_info}");
		
		# order = order_info[0];
		
		# amount = Decimal();
		# success = order["state"] != "canceled";
		# if success:
			# amount = Decimal(order["accFillSz"]);
			# if order["feeCcy"] == token:
				# amount -= abs(Decimal(order["fee"]));
		
		amount = Decimal();
		for order in order_info:
			amount += Decimal(order["accFillSz"]);
			if order["feeCcy"] == token:
				amount -= abs(Decimal(order["fee"]));
		
		return amount;
	
	def getOrderInfo(self, _symbol, orderid):
		self.info(f"getOrderInfo({_symbol}, {orderid}) call");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.error(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		params = {
			"instId":symbol,
			"ordId":orderid
		};
		
		try:
			res = self.call(f"v5/trade/order", params=params, _type="GET");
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
			self.ws.send(json.dumps({"op":"subscribe", "args":[{"channel":"books", "instId":symbol}]}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"op":"subscribe", "args":[{"channel":"tickers", "instId":symbol}]}));
			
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
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[{"channel":"books", "instId":symbol}]}));
		else:
			self.ws.send(json.dumps({"op":"unsubscribe", "args":[{"channel":"tickers", "instId":symbol}]}));
				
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
		
		try:
			timestamp = int(time.time());
			toSign = str(timestamp) + "GET" + "/users/self/verify";
			signed = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
			signed64 = base64.b64encode(signed);
			
			params = {
				"apiKey":self.key,
				"passphrase":self.passphrase,
				"timestamp":str(timestamp),
				"sign":signed64.decode("utf-8")
			};
			
			self.ws_account.send(json.dumps({"op":"login", "args":[params]}));
		except Exception as e:
			self.info(traceback.format_exc());
	
	def onNotification(self, message):
		if message["event"] == "subscribe":
			if "arg" not in message or "instId" not in message["arg"]:
				return; # TODO: maybe send some message about notifications that we don't really need?
		
			symbol = message["arg"]["instId"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle subscription");
				return;
			
			channel = self.getChannel(_symbol);
			self.info(f"handling subscription - {_symbol}, {channel}");
		
		elif message["event"] == "unsubscribe":
			if "arg" not in message or "instId" not in message["arg"]:
				return; # TODO: maybe send some message about notifications that we don't really need?
		
			symbol = message["arg"]["instId"];
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None:
				self.error(f"failed to find general symbol for {symbol}; can't handle unsubscription");
				return;
			
			channel = self.getChannel(_symbol);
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
		symbol = message["instId"];
		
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
		
		self.ticker[symbol] = {"bid":Decimal(message["bidPx"]), "ask":Decimal(message["askPx"])};
	
	def onOrderBook(self, symbol, action, message):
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
		
		if symbol in self.order_book and self.order_book[symbol]["ts"] >= int(message["ts"]):
			self.info("dropping outdated orderbook update message");
			return;
		
		if action == "snapshot":
			asks = {Decimal(x[0]):Decimal(x[1]) for x in message["asks"]};
			bids = {Decimal(x[0]):Decimal(x[1]) for x in message["bids"]};
			timestamp = int(message["ts"]);
			
			self.setOrderBook(symbol, asks, bids, update_time=timestamp, custom_data={"ts":timestamp});
			
		else:
			if symbol not in self.order_book:
				self.error(f"failed to update orderbook for {symbol}, no previous orderbook snapshot");
				return;
			
			asks = {Decimal(x[0]):Decimal(x[1]) for x in message["asks"]};
			bids = {Decimal(x[0]):Decimal(x[1]) for x in message["bids"]};
			timestamp = int(message["ts"]);
			
			self.updateOrderBook(symbol, asks, bids, update_time=timestamp);
			self.order_book[symbol]["ts"] = int(message["ts"]);
	
	def onMessage(self, message):
		try:
			if message == "pong": return;
			
			message = json.loads(message);
			
			if "event" in message:
				return self.onNotification(message);
			
			if "arg" not in message:
				self.info(f"invalid or unexepected message received; missing 'arg' field: {message}");
				return;
			
			if "channel" not in message["arg"]:
				self.info(f"invalid or unexepected message received; missing 'channel' field in arguments: {message}");
				return;
			
			if message["arg"]["channel"] == "tickers":
				return self.onTicker(message["data"][0]);
			
			if message["arg"]["channel"] == "books":
				return self.onOrderBook(message["arg"]["instId"], message["action"], message["data"][0]);
			
			self.info("[INFO] unexpected message received:", message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onAccountUpdate(self, message):
		for detail in message:
			symbol = detail["ccy"];
			
			try:
				amount = Decimal(detail["availBal"]);
			except:
				try:
					amount = Decimal(detail["availEq"]);
				except:
					amount = Decimal();
			
			_symbol = self.getGeneralSymbol(symbol);
			if _symbol is None: _symbol = symbol;
			
			self.wallets[symbol] = amount;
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
	
	def onMessageAccount(self, message):
		try:
			if message == "pong": return;
			
			message = json.loads(message);
			
			if "event" in message:
				if message["event"] == "subscribe":
					self.info(f"subscribe notification received: {message}");
					return;
				
				if message["event"] == "login" and message["code"] == "0":
					self.info(f"login successful, subscribing to account data...");
					self.ws_account.send(json.dumps({"op":"subscribe", "args":[{"channel": "account"}]}));
				else:
					self.info(f"login failed: {message}");
				return;
			
			
			if "arg" not in message:
				self.info(f"invalid or unexepected message received; missing 'arg' field: {message}");
				return;
				
			if "channel" not in message["arg"]:
				self.info(f"invalid or unexepected message received; missing 'channel' field in arguments: {message}");
				return;
			
			if message["arg"]["channel"] == "account":
				return self.onAccountUpdate(message["data"][0]["details"]);
			
			self.info("[INFO] unexpected message received:", message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
