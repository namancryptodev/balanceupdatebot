import time, json, traceback;
from collections import defaultdict

import requests, websocket, urllib.parse;
import hashlib, hmac, gzip, base64;
import decimal;

from threading import Thread;
from datetime import datetime;
from decimal import Decimal;

from .base.exchange import Exchange;
from .base.exceptions import *;

class Huobi(Exchange):
	def __init__(self, info={}, logger=None):
		Exchange.__init__(self,
			exchange_name ="huobi",
      		url = "https://api.huobi.pro/",
			key = info.get("key", ""),
			secret = info.get("secret", ""),
			update_delay = False,
			direct_deposit = True,
			logger = logger
		);
		
		self.accountid = info.get("accountid", 0);
		
		self.precision_amount, self.precision_price = self.getFilters();
		if len(self.precision_amount) == 0 or len(self.precision_price) == 0: raise Exception("[ERROR] [Huobi] failed to get market filters");
		
		# self.chains = self.getChains();
		# if len(self.chains) == 0: raise Exception("[ERROR] [Huobi] failed to get list of chains");
		
		self.last_pong = 0;
		self._startOrderBookThreads();
	
	
	def startWS(self):
		if self.ws is not None:
			return;
		
		self.info("Starting WS...");
		self.ws = websocket.WebSocketApp("wss://api.huobi.pro/ws", on_open=self.onOpen, on_close=self.onClose, on_message=self.onMessage, on_error=self.onError);
		
		self.ws_thread = Thread(target=self.threadFun, args=(self.ws,));
		self.ws_thread.start();
	
	def startPrivateWS(self):
		if self.ws_account is not None:
			return;
		
		if self.key == "" or self.secret == "":
			self.error(f"Could not start private WebSocket connection without key/secret");
			return;
		
		self.ws_account = websocket.WebSocketApp("wss://api.huobi.pro/ws/v2", on_open=self.onOpenAccount, on_close=self.onCloseAccount, on_message=self.onMessageAccount, on_error=self.onErrorAccount);
		
		self.ws_account_thread = Thread(target=self.threadFun, args=(self.ws_account,));
		self.ws_account_thread.start();
		
		# self.updateWallet();
		
	
	## API calls & signing
	def get_sign_params(self):
		return {
			"AccessKeyId":self.key,
			"SignatureMethod":"HmacSHA256",
			"SignatureVersion":2,
			"Timestamp":datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S'),
		};
	
	def get_sign_ws_params(self):
		return {
			"accessKey":self.key,
			"signatureMethod":"HmacSHA256",
			"signatureVersion":"2.1",
			"timestamp":datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%S')
		};
	
	def sign(self, method, path, params):
		host = urllib.parse.urlparse(self.url).hostname;
		sortedParams = sorted(params.items(), key=lambda d: d[0], reverse=False);
		mainParams = self.get_sign_params();
		
		toSign = [method, host, "/"+path, urllib.parse.urlencode(mainParams)];
		toSign = "\n".join(toSign);
		if len(params) > 0:
			toSign += "&" + urllib.parse.urlencode(sortedParams);
		
		signature = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signature = base64.b64encode(signature).decode();
		
		mainParams.update({"Signature":signature});
		return mainParams;
	
	def sign_ws(self):
		host = urllib.parse.urlparse(self.url).hostname;
		params = self.get_sign_ws_params();
		
		toSign = ["GET", host, "/ws/v2", urllib.parse.urlencode(params)];
		toSign = "\n".join(toSign);
		
		signature = hmac.new(self.secret.encode("utf-8"), toSign.encode("utf-8"), hashlib.sha256).digest();
		signature = base64.b64encode(signature).decode();
		
		params["signature"] = signature;
		return params;
	
	def get(self, path, params=None):
		res = requests.get(self.url+path, params=params);
		
		if res.status_code == 200:
			return res.json()["data"];
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	def call(self, path, params=None, _type="GET"):
		if len(self.key) == 0 or len(self.secret) == 0:
			raise UnauthorizedError("No key/secret specified");
		
		_type = _type.upper();
		if _type != "GET" and _type != "POST":
			raise BadRequestError("invalid call type");
		
		if params is None:
			params = {};
		
		if _type == "GET":
			params.update(self.sign(_type, path, params));
			sortedParams = sorted(params);
			newParams = {k:params[k] for k in sortedParams if k != "Signature"};
			newParams["Signature"] = params["Signature"];
			res = requests.get(self.url+path, params=urllib.parse.urlencode(newParams));
		else:
			params.update(self.sign(_type, path, params));
			sortedParams = sorted(params);
			newParams = {k:params[k] for k in sortedParams if k != "Signature"};
			newParams["Signature"] = params["Signature"];
			url = self.url+path + "?" + urllib.parse.urlencode(newParams);
			res = requests.post(url, data=json.dumps(params), headers={"content-type":"application/json"});
		
		if res.status_code == 200:
			res = res.json();
			if ("status" in res and res["status"] == "ok") or ("code" in res and res["code"] == 200):
				return res["data"];
			
			if "code" not in res or type(res["code"]) == str: res["code"] = 500;
			raise ERROR_MAPPING[res["code"]](res);
		
		raise ERROR_MAPPING[res.status_code](res.content);
	
	
	## API FUNCTIONS
	def getCurrencies(self):
		self.info("getCurrencies() call");
	
		try:
			res = self.get("v1/common/currencys");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
		
	def getSymbols(self):
		self.info("getSymbols() call");
		
		try:
			res = self.get("v2/settings/common/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return [x["sc"] for x in res if x.get("state", "offline") == "online"];
	
	def getTickers(self):
		self.info("getTickers() call");
		
		try:
			res = self.get("market/tickers");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {
			x["symbol"].upper(): {
				"last":Decimal(str(x["close"])),
				"ask":Decimal(str(x["ask"]) or 0),
				"bid":Decimal(str(x["bid"]) or 0),
				"volume":Decimal(str(x["vol"]))
			}
			for x in res};
		
	def getFilters(self):
		self.info("getFilters() call");
		
		try:
			res = self.get("v1/common/symbols");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		amount = {};
		price = {};
		for data in res:
			if "amount-precision" not in data or "price-precision" not in data: continue;
			
			amount[data["symbol"]] = Decimal(data["amount-precision"]);
			price[data["symbol"]] = Decimal(data["price-precision"]);
		
		return amount, price;
	
	def getChains(self):
		self.info("getChains() call");
		
		try:
			res = self.get("v2/reference/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return {x["currency"].upper():{y["chain"]:y["displayName"] for y in x["chains"]} for x in res};
		
	def getWithdrawalFees(self):
		self.info("getWithdrawalFees() call");
		
		try:
			res = self.get("v2/reference/currencies");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		fees = {};
		for x in res:
			symbol = x["currency"].upper();
		
			if len(x["chains"]) == 0:
				continue;
			
			for chain in x["chains"]:
				if chain["displayName"] in ["ETH", "ERC20", "TRX1"]:
					fees[symbol] = [chain["transactFeeWithdraw"], chain["withdrawPrecision"]];
					break;
		
		return fees;
	
	def getAccounts(self):
		self.info("getAccounts() call");
		
		try:
			res = self.call("v1/account/accounts", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res;
	
	def getWallets(self):
		self.info("getWallets() call");
		
		try:
			res = self.call(f"v1/account/accounts/{self.accountid}/balance", _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;

		wallets = defaultdict(Decimal)
		for wallet in res["list"]:
			currency = wallet["currency"].upper()
			if wallet["type"] in ("trade", "frozen"):
				balance = Decimal(wallet["balance"])
				if balance > 0:
					wallets[currency] += balance

		wallets = dict(wallets)
		return wallets;

	def getWithdrawalAddress(self, symbol):
		self.info(f"getWithdrawalAddress({symbol}) call");
		
		try:
			res = self.call("v2/account/withdraw/address", params={"currency":symbol.lower()}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[0] if len(res) > 0 else None;
	
	def getDepositAddress(self, _symbol):
		self.info(f"getDepositAddress({_symbol}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		try:
			res = self.call("v2/account/deposit/address", params={"currency":symbol.lower()}, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		address = None;
		chains = self.chains[symbol];
		for chain in res:
			chainName = chains[chain["chain"]]
			if chainName in ["ERC20", "ETH"]: # TRX1 for TRON
				address = chain["address"];
				break;
		
		if address is None:
			raise NoDepositAddressError(f"[ERROR] failed to find a proper deposit address; {res}");
		
		return address;
	
	def generateDepositAddress(self, symbol):
		self.info(f"generateDepositAddress({symbol}) call");
		
		return self.getDepositAddress(symbol);
	
	def withdraw(self, _symbol, amount, address):
		self.info(f"withdraw({_symbol}, {amount}, {address}) call");
		_symbol = _symbol.upper();
		amount = Decimal(str(amount));
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		chain = None;
		for _chain,name in self.chains[symbol].items():
			if name in ["ETH", "ERC20", "TRX1"]:
				chain = _chain;
		
		if chain is None:
			self.info(f"Failed to find a proper withdrawal chain for {symbol}");
			raise Exception(f"Failed to find a proper withdrawal chain for {symbol}");
		
		self.withdrawal_fees = self.getWithdrawalFees();
		try:
			fee = Decimal(self.withdrawal_fees[symbol][0]);
			precision = Decimal(self.withdrawal_fees[symbol][1]);
		except Exception as e:
			self.info(f"Failed to find withdrawal fees for {symbol}");
			raise Exception(f"Failed to find withdrawal fees for {symbol}");
		
		amount = amount.quantize(Decimal(str(1/10**precision)), decimal.ROUND_DOWN);
		
		params = {
			"wallet":"exchange",
			"currency":symbol.lower(),
			"address":address,
			"amount":str(amount-fee),
			"chain":chain,
			"fee":str(fee)
		}
		
		try:
			res = self.call("v1/dw/withdraw/api/create", params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		withdrawal_status = self.getWithdrawalStatus(_symbol, res);
		success = withdrawal_status not in ["failed", "canceled", "reject", "wallet-reject", "confirm-error", "repealed"];
		
		return success, amount-fee;
	
	def getWithdrawalStatus(self, _symbol, withdrawal_id):
		self.info(f"getWithdrawalStatus({_symbol}, {withdrawal_id}) call");
		_symbol = _symbol.upper();
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None: symbol = _symbol;
		
		params = {
			"currency":symbol.lower(),
			"type":"withdraw",
			"from":withdrawal_id,
			"size":1
		};
		
		try:
			res = self.call("v1/query/deposit-withdraw", params=params, _type="GET");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		return res[0]["state"];
		
	def order(self, _symbol, price, amount, type="fok"):
		self.info(f"order({_symbol}, {price}, {amount}, {type}) call");
		
		order_type = None;
		type = type.lower();
		if type == "limit":
			order_type = "limit";
		elif type == "fok":
			order_type = "limit-fok";
		elif type == "ioc":
			order_type = "ioc";
		
		if order_type is None:
			self.info(f"\tcall fail: unknown order type '{type}'");
			raise ValueError(f"unknown order type '{type}'");
		
		symbol = self.getLocalSymbol(_symbol);
		if symbol is None:
			self.info(f"\tcall fail: unknown symbol {_symbol}");
			raise ValueError(f"unknown symbol {_symbol}");
		
		if symbol not in self.precision_amount:
			self.info(f"\tcall fail: invalid amount precision for {_symbol}");
			raise KeyError(f"invalid amount precision for {_symbol}");
		
		if symbol not in self.precision_price:
			self.info(f"\tcall fail: invalid price precision for {_symbol}");
			raise KeyError(f"invalid price precision for {_symbol}");
		
		amount = Decimal(str(amount));
		price = Decimal("{0:f}".format(price));
		
		# amount = round(amount, int(self.precision_amount[symbol]));
		# price = round(price, int(self.precision_price[symbol]));
		
		price = self._floor(price, self.precision_price[symbol]);
		amount = self._floor(amount, self.precision_amount[symbol]);
		
		is_buy = amount > 0;
		
		params = {
			"account-id":self.accountid,
			"symbol":symbol,
			"type":f"buy-{order_type}" if is_buy else f"sell-{order_type}",
			"price":"{0:f}".format(price),
			"amount":"{0:f}".format(abs(amount))
		}
		
		try:
			res = self.call("v1/order/orders/place", params, _type="POST");
		except CallError as ce:
			self.error(f"\tcall fail: {str(ce)}");
			raise;
		
		order_id = res;
		
		order_info = None;
		start = time.time();
		while order_info is None and time.time()-start < 5:
			time.sleep(0.35);
			try:
				order_info = self.getOrderInfo(order_id);
				if "state" in order_info and order_info["state"] in ["created", "submitted", "partial-filled", "canceling"]:
					order_info = None;
			
			except Exception as e:
				order_info = None;
		
		self.info(order_info);
		
		amount = Decimal(order_info["field-amount"]);
		
		if is_buy:
			amount -= Decimal(order_info["field-fees"]);
		
		return amount;
	
	def getOrderInfo(self, orderid):
		self.info(f"getOrderInfo({orderid}) call");
		
		try:
			res = self.call(f"v1/order/orders/{orderid}", _type="GET");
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
			self.ws.send(json.dumps({"sub":f"market.{symbol}.depth.step0", "id":str(id)}));
			
		elif type == "ticker":
			self.subscribed.append([_symbol, "ticker"]);
			self.ws.send(json.dumps({"sub":f"market.{symbol}.bbo", "id":str(id)}));
			
		else:
			self.info(f"\tsubscribe fail: invalid subscribe type '{type}'")
			raise ValueError(f"invalid subscribe type '{type}'");
		
		return True;
	
	def unsubscribe(self, _symbol, type="orderbook"):
		self.info(f"unsubscribe({_symbol}, {type}) call");
		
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
		self.ws.send(json.dumps({"unsub":f"market.{symbol}.depth.step0" if type == "orderbook" else f"market.{symbol}.bbo", "id":str(id)}));
				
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
			params = self.sign_ws();
			params["authType"] = "api";
			
			request = {
				"action":"req",
				"ch":"auth",
				"params":params
			};
			
			self.ws_account.send(json.dumps(request));
		except:
			self.info(traceback.format_exc());
	
	def onPing(self, message):
		if time.time() - self.last_pong > 60:
			# self.info(f"sending pong {message['ping']}");
			self.last_pong = time.time();
		
		# self.info(f"sending pong {message['ping']}");
		self.ws.send(json.dumps({"pong":message["ping"]}));
	
	def onNotification(self, message):
		if "subbed" in message:
			channel = int(message["id"]);
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"failed to find local symbol for {_symbol}; can't handle subscription");
				return;
			
			self.info(f"handling subscription - {_symbol}, {channel}");
		
		elif "unsubbed" in message:
			channel = int(message["id"]);
			_symbol = self.getSymbol(channel);
			symbol = self.getLocalSymbol(_symbol);
			if symbol is None:
				self.error(f"could not find local symbol for {_symbol}, can't handle unsubscription");
				return;
			
			self.info(f"handling unsubscription - {_symbol}, {message['id']}");
		
			if symbol in self.ticker:
				del self.ticker[symbol];
				self.info(f"\tremoved {symbol} from ticker data");
			
			if symbol in self.order_book:
				self.removeOrderBook(symbol);
				self.info(f"\tremoved {symbol} from orderbook");
			
			self.removeChannelMapping(None, _symbol);
			self.info(f"\tremoved channel mapping for {_symbol}");
	
	def onTicker(self, message):
		symbol = message["ch"].split(".")[1];
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"could not find general symbol for {symbol}, can't handle ticker update");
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
			
		self.ticker[symbol] = {"bid":Decimal(str(message["tick"]["bid"])), "ask":Decimal(str(message["tick"]["ask"]))};
	
	def onOrderBook(self, message):
		symbol = message["ch"].split(".")[1];
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None:
			self.error(f"could not find general symbol for {symbol}, can't handle orderbook update");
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
		
		asks = {Decimal(str(x[0])):Decimal(str(x[1])) for x in message["tick"]["asks"]};
		bids = {Decimal(str(x[0])):Decimal(str(x[1])) for x in message["tick"]["bids"]};
		
		self.setOrderBook(symbol, asks, bids, update_time=int(message["ts"]));
	
	def onMessage(self, message):
		try:
			message = gzip.decompress(message).decode("utf-8");
			message = json.loads(message);
			
			if "id" in message: message["id"] = int(message["id"]);
			
			if "ping" in message:
				return self.onPing(message);
			
			if "status" in message:
				if message["status"] != "ok":
					self.error(f"WS message error: {message}");
					return;
				
				if "subbed" in message or "unsubbed" in message:
					return self.onNotification(message);
			
			if "ch" in message:
				if "depth" in message["ch"]:
					return self.onOrderBook(message);
					
				elif "bbo" in message["ch"]:
					return self.onTicker(message);
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");
	
	def onBalanceUpdate(self, message):
		data = message["data"];
		symbol = data["currency"].upper();
			
		_symbol = self.getGeneralSymbol(symbol);
		if _symbol is None: _symbol = symbol;

		if data["accountType"] != "trade" or data["accountId"] != int(self.accountid):
			return;
		
		new_amount = Decimal(data["balance"]);
		old_amount = self.wallets.get(symbol, Decimal());
		if new_amount == old_amount:
			return;
		
		self.wallets[symbol] = new_amount;
		self.info(f"Updated wallet balance for {_symbol}, new balance: {self.wallets[symbol]}");
		self.info(self.wallets);

		if self.balanceCallback is not None:
			self.balanceCallback();

		if self.saveWalletBalanceCallback is not None:
			self.saveWalletBalanceCallback(self.exchange_name, self.wallets)
	

	
	def onMessageAccount(self, message):
		try:
			message = json.loads(message);
			# self.info("WS Account message:", message);
			
			if "action" not in message:
				self.info(f"account websocket message is missing 'action' field; {message}");
				return;
			
			if message["action"] == "req" and message["ch"] == "auth":
				self.ws_account.send(json.dumps({"action":"sub", "ch":"accounts.update#2"}));
				return;
			
			if message["action"] == "ping":
				message["action"] = "pong";
				self.ws_account.send(json.dumps(message));
				return;
			
			if message["action"] == "push" and "accounts.update" in message["ch"]:
				return self.onBalanceUpdate(message);
			
			
		except Exception as e:
			self.error(f"{traceback.format_exc()}");