import zmq;
import time;
import logging;
import math;
import traceback;
import datetime;
import statistics;
from threading import Thread, Lock;
from decimal import Decimal;
from copy import deepcopy;
from collections import defaultdict;

from callback import Callback;
from pushover import Pushover;

VERSION_ = "0.8.411";

class CoreConnection(Callback):
	def __init__(self, settings=None, pushover=None, logger=None):
		Callback.__init__(self);
		self._logger = logging.getLogger(logger);
		
		if pushover is None:
			pushover = {};
		
		self._pushover = Pushover(pushover.get("user", ""), pushover.get("token", ""));
		self._settings = defaultdict(lambda: defaultdict(dict));
		if settings:
			self._settings.update(settings);
		
		self._context = zmq.Context();
		self._poller = zmq.Poller();
		self._socket_pull = None;
		self._thread = None;
		self._heartbeat_thread = None;
		self._running = False;
		self._sockets_exchanges = {};
		
		self.addCallback("internal", "exchange.new", self._registerExchange);
		self.addCallback("internal", "exchange.dc", self._exchangeDisconnected);
		self.addCallback("internal", "heartbeat", self._heartbeat);
		self.debug("debug enabled");
	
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
	
	
	def onSettingsUpdate(self, snapshot, changes, read_time):
		doc = None;
		for doc in snapshot:
			if doc.id == "core":
				break;
		
		if doc is None or doc.id != "core":
			return;
		
		self._settings = {}; # reset settings, we're getting full snapshot
		data = doc.to_dict() if doc.exists else {};
		
		for symbol,settings in data.items():
			self._settings[symbol] = {k:Decimal(v) for k,v in settings.items() if v != ""};
	
	def onPushoverUpdate(self, snapshot, changes, read_time):
		doc = None;
		for doc in snapshot:
			if doc.id == "pushover":
				break;
	
		if doc is None:
			return;
	
		data = doc.to_dict();
		if data is None:
			data = {};
		
		self._pushover.user = data.get("user", "");
		self._pushover.token = data.get("token", "");

	def _heartbeat(self, message):
		self.info("Heartbeat message received");
		port = message["port"];
		
		socket = self._context.socket(zmq.REQ);
		socket.connect(f"tcp://127.0.0.1:{port}");
		
		poller = zmq.Poller();
		poller.register(socket, zmq.POLLIN);
		
		try:
			socket.send_json({});
		except:
			raise RuntimeError("could not respond to heartbeat");
		
		socks = dict(poller.poll(7500));
		poller.unregister(socket);
		
		if socket not in socks:
			raise RuntimeError(f"no response from heartbeat monitor");
		
		socket.recv_json();
		return 0;

	def _registerExchange(self, message):
		name = message["exchange"].lower();
		ip = message["ip"];
		port = message["port"];
		
		socket = self._context.socket(zmq.REQ);
		# socket.connect(f"tcp://{ip}:{port}");
		socket.connect(f"tcp://127.0.0.1:{port}");

		self._sockets_exchanges[name] = socket;
		# self._poller.register(socket, zmq.POLLIN);
		
		self.info(f"Registering new exchange module '{name}' from {ip}:{port}");
		
		try:
			res = self.send(name, {"type":"internal", "action":"registered"});
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
			res = {"result":-1};
			del self._sockets_exchanges[name];
		
		if "result" not in res or res["result"] != 0:
			self.error(f"... registration failed; {res}");
			return -1;
		
		self.info(f"'{name}' registered and connection established");
		
		return 0;
	
	def _exchangeDisconnected(self, message):
		exchange_name = message.get("exchange", None);
		if exchange_name is None:
			return -1;
			
		self.info(f"Exchange '{exchange_name}' disconnected");
		
		# exchange_name = exchange_name.lower();
		# socket = self._sockets_exchanges.get(exchange_name, None);
		# if socket is not None:
			# self._poller.unregister(socket);
		
		self._sockets_exchanges.pop(exchange_name.lower(), None);
		return 0;
	
	def _main(self):
		if self._socket_pull is None:
			self._running = False;
			self._thread = None;
			self._heartbeat_thread = None;
			return;
		
		self._poller.register(self._socket_pull, zmq.POLLIN);
		
		while self._running:
			try:
				socks = dict(self._poller.poll(1000));
				
				if self._socket_pull in socks:
					message = self._socket_pull.recv_json();
					type = message.get("type", None);
					action = message.get("action", None);
					
					if type is None or action is None:
						continue;
					
					try:
						self.call(type, action, message.get("data", None));
						# t = Thread(target=self.call, args=(type, action, message.get("data", None)));
						# t.start();
					except Exception as e:
						self.error(f"Network callback error; {str(e)}");
						self.error(traceback.format_exc());
			
			except Exception as e:
				self.error(str(e));
		
		self._poller.unregister(self._socket_pull);
		self._thread = None;
		self._heartbeat_thread = None;
	

	def start(self):
		if self._running:
			raise Exception("already running");
		
		self._socket_pull = self._context.socket(zmq.PULL);
		self._socket_pull.bind("tcp://127.0.0.1:42000");
		
		self._running = True;
		self._thread = Thread(target=self._main);
		self._thread.start();
		
		# def hb(self):
			# while self._running:
				# self.info(f"[HEARTBEAT] {self._thread == None} & {self._heartbeat_thread == None} & {self._running}");
				# time.sleep(10);
		
		# self._heartbeat_thread = Thread(target=hb, args=(self,));
		# self._heartbeat_thread.start();
	
	def stop(self):
		self._running = False;
		
		while self._thread is not None:
			time.sleep(0.1);
		
		while self._heartbeat_thread is not None:
			time.sleep(0.1);
		
		if self._socket_pull is not None:
			self._socket_pull.close();
			self._socket_pull = None;
	
	def send(self, exchange_name, data):
		ex = self._sockets_exchanges.get(exchange_name, None);
		if ex is None:
			raise ValueError(f"invalid exchange {exchange_name}");
		
		poller = zmq.Poller();
		poller.register(ex, zmq.POLLIN);
		
		try:
			ex.send_json(data);
		except:
			msg = ex.recv_json(); # free last message
			self.warning(f"unread network message skipped; {msg}");
			try:
				ex.send_json(data);
			except:
				raise RuntimeError(f"[FATAL] could not fix pipe, SHOULD NOT HAPPEN AT ALL; needs restart");
		
		socks = dict(poller.poll(7500));
		poller.unregister(ex);
		
		if ex not in socks:
			raise RuntimeError(f"no response from exchange"); # TODO: might want to check connection after, TODO: custom exception?
		
		return ex.recv_json();


class Core(CoreConnection):
	_zero = Decimal();
	_threshold = Decimal("0.00000001");
	
	def __init__(self, strategy, db=None, *args, **kwargs):
		CoreConnection.__init__(self, *args, **kwargs);
		
		self._times_lock = Lock();
		
		self.strategy = strategy;
		self._db = db;
		self.orderbook = defaultdict(lambda: defaultdict(dict));
		self.wallet = defaultdict(lambda: defaultdict(Decimal));
		self.orderbook_locks = defaultdict(lambda: defaultdict(Lock));
		
		self.next = time.time()+60;
		self.failed = 0;
		self.success = 0;
		self.fails = defaultdict(int);
		self.times = [];
		self.ts_delays = [];
		
		self.addCallback("orderbook", "update", self.orderbookCallback);
		self.addCallback("orderbook", "delete", self.orderbookDeleteCallback);
		self.addCallback("wallet", "delete", self.walletDeleteCallback);
		self.addCallback("balance", "update", self.balanceCallback);
		
		self._pushover.push("Status changed", f"Core v{VERSION_} started with strategy '{self.strategy}'");
	
	def _exchangeDisconnected(self, message):
		res = super()._exchangeDisconnected(message);
		if res == -1:
			return -1;
		
		self.orderbook.pop(message["exchange"].lower(), None);
		self.wallet.pop(message["exchange"].lower(), None);
		return 0;
	
	def getSettings(self, symbol):
		return deepcopy(self._settings.get(symbol, {}));
	
	def getOrderBook(self, exchange, symbol):
		return deepcopy(self.orderbook.get(exchange, {}).get(symbol, {}));
	
	def balanceCallback(self, message):
		old_wallet = None;
		
		try:
			exchange_name = message["exchange"].lower();
			wallet = message["wallet"];
			
			if exchange_name in self.wallet: 
				old_wallet = self.wallet[exchange_name];
			
			self.wallet[exchange_name] = {k:Decimal(v) for k,v in wallet.items()};
		except Exception as e:
			self.error(f"Wallet update failed; {str(e)}");
			self.error(traceback.format_exc());
			
			try:
				if old_wallet is not None:
					self.wallet[exchange_name] = old_wallet;
			except:
				pass;
			
			return;
		
		self.info(f"Updated wallet for {exchange_name}; {self.wallet[exchange_name]}");
	
	def orderbookDeleteCallback(self, message):
		exchange = message.get("exchange", None);
		symbols = message.get("pairs", None);
		
		if exchange is None:
			self.warning(f"Could not remove orderbooks from memory, insufficient information; {message}");
			return False;
		
		if exchange not in self.orderbook:
			self.info(f"No orderbooks to remove for '{exchange}'");
			return False;
		
		if symbols is None:
			self.orderbook.pop(exchange, None);
			self.info(f"Removed all orderbooks memory for exchange '{exchange}'");
			return True;
		
		ob = self.orderbook[exchange];
		for symbol in symbols:
			ob.pop(symbol, None);
		
		self.info(f"Removed {symbols} from orderbook memory for exchange '{exchange}'");
		return True;
	
	def walletDeleteCallback(self, message):
		exchange = message.get("exchange", None);
		
		if exchange is None:
			self.warning(f"Could not remove orderbooks from memory, insufficient information; {message}");
			return False;
		
		if exchange not in self.wallet:
			self.info(f"No wallets to remove for '{exchange}'");
			return False;
		
		self.wallet.pop(exchange, None);
		self.info(f"Removed wallet memory for exchange '{exchange}'");
		return True;
	
	def orderbookCallback(self, message):
		_start = time.time();
		
		exchange_name = message["exchange"].lower();
		symbol = message["symbol"]; # this should always be general symbol
		timestamp = message["ts"];
		
		# self.info(f"Received orderbook from {exchange_name}; {message}");
		
		# with self.orderbook_locks[exchange_name][symbol]:
		current_ts = self.orderbook[exchange_name][symbol].get("ts", 0);
		if current_ts > timestamp:
			self.warning(f"Skipping old orderbook for '{exchange_name}'; timestamp received: {timestamp}, current timestamp: {current_ts}");
			return False;
		
		self.orderbook[exchange_name][symbol] = {
			# "asks":[[Decimal(y) for y in x] for x in message["data"]["asks"]],
			# "bids":[[Decimal(y) for y in x] for x in message["data"]["bids"]],
			"asks":[[Decimal(x[0]), Decimal(x[1])] for x in message["data"]["asks"]],
			"bids":[[Decimal(x[0]), Decimal(x[1])] for x in message["data"]["bids"]],
			"ts":timestamp
		}
		
		if time.time() > self.next:
			self.next += 60;
			if len(self.times) > 100000:
				self.times = self.times[-100000:];
				
			if len(self.ts_delays) > 20000:
				self.ts_delays = self.ts_delays[-20000:];
			
			self.info(f"[STATS] average time {round(statistics.fmean(self.times)*1000, 2)}ms; min delay {round(min(self.ts_delays))}ms, average ts delay {round(statistics.fmean(self.ts_delays))}ms, max delay {round(max(self.ts_delays))}ms, processed {self.success}, skipped {self.failed}; fails by exchange: {dict(self.fails)}");
		
		diff = time.time()*1000 - timestamp;
		self.ts_delays.append(diff);
			
		if diff >= 5000:
			self.failed += 1;
			self.fails[exchange_name] += 1;
			# self.times.append(time.time()-_start);
			
			# self.warning(f"[{exchange_name}] [{symbol}] OB update is {round(diff)}ms old; timer: {message['diff']}; skipping trade calculations, so core can catch up...");
			return False;
		
		elif diff >= 1500:
			self.failed += 1;
			self.fails[exchange_name] += 1;
			# self.times.append(time.time()-_start);
			return False;
		
		targets = list(self.orderbook.keys());
		targets = [x for x in targets if x in self._sockets_exchanges and symbol in self.orderbook[x]]; # only exchanges with established connection and orderbook for symbol
		
		self.success += 1;
		
		if exchange_name not in targets: # no connection to the updated exchange for some reason?
			self.warning(f"We have no connection to the exchange that updated OB (?), skipping strategy call...");
			# self.times.append(time.time()-_start);
			return False;
		
		targets.remove(exchange_name);

		if not targets:
			# self.warning(f"There are no other orderbooks for {symbol}; only {exchange_name}");
			# self.times.append(time.time()-_start);
			return False;
		
		try:
			if self.strategy is not None:
				self.strategy.call(self, symbol, exchange_name, targets, timestamp);
				# t = Thread(target=self.strategy.call, args=(self, symbol, exchange_name, targets, timestamp));
				# t.daemon = True;
				# t.start();
		except Exception as e:
			self.error(str(e));
			self.error(traceback.format_exc());
		
		# with self._times_lock:
		try:
			self.times.append(time.time()-_start);
		except:
			self._running = False;
			self.error(str(e));
			self.error(traceback.format_exc());

	def calculateArbitrage(self, asks, bids, min_diff=Decimal("0.01"), min_profit=Decimal("0.125"), maximum_amount=Decimal(math.inf), quote_available=Decimal(math.inf), tokens_available=Decimal(math.inf)):
		min_diff = 1 + Decimal(min_diff);
		
		# quote_available = Decimal(str(quote_available));
		# tokens_available = Decimal(str(tokens_available))
		
		buy_price = None;
		sell_price = None;
		buy_cost = Core._zero;
		sell_cost = Core._zero;
		tokens_sold = Core._zero;
		
		# asks_str = "\r\n\t\t\t".join([str([str(y) for y in x]) for x in asks[:5][::-1]]);
		# bids_str = "\r\n\t\t\t".join([str([str(y) for y in x]) for x in bids[:5]]);
		
		# _log_str = f"\r\n\t\t\t{asks_str}\r\n\t\t\t-------------\r\n\t\t\t{bids_str}";
		# self.debug(_log_str);
		
		# bid > ask
		# _logged = False;
		while asks and bids and quote_available > Core._threshold and tokens_available > Core._threshold and tokens_sold < maximum_amount:
			while asks and asks[0][1] <= 0:
				del asks[0];
			
			while bids and bids[0][1] <= 0:
				del bids[0];
			
			if not asks or not bids:
				break;
			
			# if not _logged:
				# self.debug(f"diff {round(bids[0][0]/asks[0][0], 4)}");
				# _logged = True;
			
			if bids[0][0]/asks[0][0] < min_diff:
				break;
			
			ask = asks[0];
			bid = bids[0];
			
			step_max = quote_available/ask[0];
			step = min(ask[1], bid[1], step_max, tokens_available, maximum_amount-tokens_sold);
			
			cost_buy = step*ask[0];
			cost_sell = step*bid[0];
			
			buy_cost += cost_buy;
			sell_cost += cost_sell;
			
			buy_price = ask[0];
			sell_price = bid[0];
			
			quote_available -= cost_buy;
			tokens_available -= step;
			tokens_sold += step;
			
			ask[1] -= step;
			bid[1] -= step;
			
		
		profit = sell_cost - buy_cost;
		
		if profit < min_profit:
			return None;
		
		if sell_price is None or buy_price is None:
			return None;
		
		return {
			"amount":tokens_sold,
			"buy_price":buy_price,
			"sell_price":sell_price,
			"buy_cost":buy_cost,
			"sell_cost":sell_cost,
			"profit":profit
		};
