import zmq;
import time;
import logging;
import traceback;
import requests;

from threading import Thread;
from decimal import Decimal;
from google.cloud import firestore;

from callback import Callback;


class ExchangeModule(Callback):
	def __init__(self, exchange, db=None, ip="127.0.0.1", port=42010, logger=None):
		Callback.__init__(self);
		self.exchange_name = type(exchange).__name__.lower();
		self._logger = logging.getLogger(logger);
		
		self._db = db;
		self._exchange = exchange; # externally created exchange object
		if self.exchange_name != "etherscan":
			self._exchange.setOrderbookCallback(self.orderbookCallback);
			self._exchange.setBalanceCallback(self.balanceCallback);
			self._exchange.setSaveWalletBalanceCallback(self.saveWalletBalanceCallback);
		
		self.ip = ip;
		self.port = port;

		self._context = zmq.Context();
		self._poller = zmq.Poller();
		self._running = False;

		self._socket_core = None;
		self._socket_tasks = None;
		self._thread = None;

		if self.exchange_name != "etherscan":
			exchange.ws_close_callback = self.publicCloseCallback;
			exchange.ws_account_close_callback = self.privateCloseCallback;

			# self.addCallback("internal", "close", self._close);
			self.addCallback("exchange", "order", self._order);
	
	## logging
	def info(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.info(msg);
		
	def error(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.error(msg);
	
	def warning(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.warning(msg);
	
	def debug(self, *args, **kwargs):
		msg = " ".join([str(x) for x in args]);
		self._logger.debug(msg);
	
	def publicCloseCallback(self):
		if self._socket_core is None:
			return;
		
		self._socket_core.send_json({
			"type":"orderbook",
			"action":"delete",
			"data":{
				"exchange":self.exchange_name
			}
		});
	
	def privateCloseCallback(self):
		if self._socket_core is None:
			return;
		
		self._socket_core.send_json({
			"type":"wallet",
			"action":"delete",
			"data":{
				"exchange":self.exchange_name
			}
		});
	
	def onSettingsUpdate(self, snapshot, changes, read_time):
		doc = None;
		for doc in snapshot:
			if doc.id == type(self._exchange).__name__.lower():
				break;
		
		if doc is None:
			return;
	
		config_new = doc.to_dict();
		
		if "subscriptions" in config_new:
			to_unsub = [x[0] for x in self._exchange.subscribed if x[1] == "orderbook" and x[0] not in config_new["subscriptions"]];
			
			for pair in to_unsub:
				self._exchange.unsubscribe(pair);
			
			self._socket_core.send_json({
				"type":"orderbook",
				"action":"delete",
				"data":{
					"exchange":self.exchange_name,
					"pairs":to_unsub
				}
			});
		
		if "pairs" in config_new:
			for _symbol,symbol in config_new["pairs"].items():
				self._exchange.addSymbolMapping(_symbol, symbol);
				
		if "tokens" in config_new:
			for _symbol,symbol in config_new["tokens"].items():
				self._exchange.addSymbolMapping(_symbol, symbol);
		
		if "subscriptions" in config_new:
			for pair in config_new["subscriptions"]:
				if [pair, "orderbook"] not in self._exchange.subscribed:
					try:
						self._exchange.subscribe(pair);
					except Exception as e:
						self.error(f"failed to subscribe to {pair}; {str(e)}");
					
					time.sleep(2);
		
		if "private" in config_new:
			private = config_new["private"];
			private_changed = False;
			
			if "key" in private and private["key"] != self._exchange.key:
				self._exchange.key = private["key"];
				private_changed = True;
			
			if "secret" in private and private["secret"] != self._exchange.secret:
				self._exchange.secret = private["secret"];
				private_changed = True;
			
			if private_changed:
				pass;
				# TODO: auth to WS?
		
		if "wallet" in config_new:
			self._exchange.wallets = config_new["wallet"];
		
		if "wallet" in config_new or "tokens" in config_new:
			if self._exchange.balanceCallback is not None:
				self._exchange.balanceCallback();
	
	def _close(self, msg=None):
		self.stop();
		return {"result":0};
	
	def _order(self, data):
		side = data.get("side", None);
		amount = data.get("amount", None);
		price = data.get("price", None);
		symbol = data.get("symbol", None);
		type = data.get("type", None);
		
		if side is None or amount is None or price is None or symbol is None:
			return {"result":-1, "error":f"at least one of the arguments is missing; {data}"};
		
		amount = Decimal(amount);
		price = Decimal(price);
		
		order_fn = self._exchange.buy if side == "buy" else self._exchange.sell;
		
		try:
			res = order_fn(symbol, price, amount, type=type);
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
			return {"result":-1, "error":str(e)};
		
		# if not res[0]:
			# return {"result":-1, "error":"order not filled"};
		
		return {"result":0, "data":{"amount":str(res)}};
	
	def _main(self):
		if self._socket_tasks is None:
			self._running = False;
			self._thread = None;
			return;
		
		while self._running:
			try:
				socks = dict(self._poller.poll(200));
				
				if self._socket_tasks not in socks:
					continue;
				
				# TODO: CAN'T CALL CLOSE/STOP FROM WITHIN _MAIN
				req = self._socket_tasks.recv_json();
				type = req.get("type", None);
				action = req.get("action", None);
				
				try:
					res = self.call(type, action, req.get("data", None));
					self._socket_tasks.send_json(res);
					
					if action == "order" and "result" in res and res["result"] == 0: # we traded
						self._exchange.updateWallet();
						
				except Exception as e:
					self.error(f"Unknown error while calling callback ({type}, {action}); {str(e)}");
					self.error(traceback.format_exc());
			
			except Exception as e:
				self.error(str(e));
				self.error(traceback.format_exc());
		
		try:
			self._poller.unregister(self._socket_tasks);
		except Exception as e:
			self.ERROR(f"unregister unexpected error {str(e)}");
		
		self._thread = None;
	
	
	def start(self):
		if self._running:
			raise Exception("already running");
		
		# res = requests.get("https://api.ipify.org?format=json");
		# ip = res.json()["ip"];
		# print(ip);
		
		self._socket_core = self._context.socket(zmq.PUSH); # update push
		self._socket_core.connect(f"tcp://127.0.0.1:42000");
		
		self._socket_tasks = self._context.socket(zmq.REP); # requests from core; unique port [orders, wallet status...]
		self._socket_tasks.bind(f"tcp://127.0.0.1:{self.port}");
		self._poller.register(self._socket_tasks, zmq.POLLIN);
		
		self._socket_core.send_json({ # register at core
			"type":"internal",
			"action":"exchange.new",
			"data":{
				"exchange":self.exchange_name,
				"port":self.port,
				"ip":"127.0.0.1"
			}
		});
		
		socks = dict(self._poller.poll(10000));
		if self._socket_tasks not in socks:
			self._socket_core.close();
			self._socket_core = None;
			
			self._poller.unregister(self._socket_tasks);
			self._socket_tasks.close();
			self._socket_tasks = None;
			
			raise RuntimeError("No initial request from core"); # timeout error
		
		# TODO: properly handle response from core, might not be initialized for some reason
		res = self._socket_tasks.recv_json();
		self._socket_tasks.send_json({"result":0});
		self.debug(res);
		
		self._running = True;
		self._thread = Thread(target=self._main);
		self._thread.start();
	
	def stop(self):
		if self._socket_core is not None:
			self._socket_core.send_json({ # unregister at core
				"type":"internal",
				"action":"exchange.dc",
				"data":{
					"exchange":self.exchange_name
				}
			});
		
		self._exchange.close();
		self._running = False;
		
		while self._thread is not None:
			time.sleep(0.1);
		
		if self._socket_core is not None:
			self._socket_core.close();
			self._socket_core = None;
		
		if self._socket_tasks is not None:
			self._socket_tasks.close();
			self._socket_tasks = None;
	
	def saveWalletBalanceCallback(self, exchange, balance):
			self.info(f"save {exchange} WalletBalance in balances collection: {balance}");
			col_ref = self._db.collection("balances").get();

			exchange_doc_ref = self._db.collection("balances").document(exchange);
			exchange_doc = exchange_doc_ref.get();

			if not exchange_doc.exists:
				col_ref.append({exchange: {}}); # create instead of set?

			doc_ref = self._db.collection("balances").document(exchange);
			doc = doc_ref.get();

			if doc.exists:
				doc_ref.update({"wallet_balance":{k:str(v) for k,v in balance.items()}});
			else:
				doc_ref.create({"wallet_balance":{k:str(v) for k,v in balance.items()}});
 
	def balanceCallback(self):
		wallets = self._exchange.getGeneralWallet();
		
		# try:
			# if self.exchange_name == "indodax":
				# try: idr_usdt = self.exchange.getTicker("USDT-IDR-ticker");
				# except: idr_usdt = 15200;
				
				# usdt_amount = (wallets["IDR"] if "IDR" in wallets else Decimal()) / idr_usdt;
				# wallets["USDT"] = round(usdt_amount, 4);
			
			# elif self.exchange_name in ["kraken", "bitfinex"] and "USD" in wallets:
				# wallets["USDT"] = wallets["USD"];
		# except:
			# pass;
	
		message = {
			"type":"balance",
			"action":"update",
			"data":{
				"exchange":self.exchange_name,
				"wallet":{k:str(v) for k,v in wallets.items()}
			}
		};
		
		try:
			self._socket_core.send_json(message);
		except Exception as e:
			self.error(str(e));
	
	# TODO: modify arguments for this callback here and in exchanges
	def orderbookCallback(self, _symbol, _timestamp=None):
		if not self._running:
			return;
		
		try:
			start = time.time()*1000;
			if _timestamp is None:
				_timestamp = start;
			
			ob = self._exchange.getOrderBook(_symbol, convert=str);
			# obb = {
				# "asks":[[str(y) for y in x] for x in ob["asks"]],
				# "bids":[[str(y) for y in x] for x in ob["bids"]]
			# };
			
			message = {
				"type":"orderbook",
				"action":"update",
				"data":{
					"exchange":self.exchange_name,
					"symbol":_symbol,
					"data":ob,
					"diff":time.time()*1000 - start,
					"ts":_timestamp
				}
			};
			
			self._socket_core.send_json(message);
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
