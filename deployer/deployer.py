import json
import subprocess;
import time;
import signal;
import os;
import argparse;
import logging;

import google.cloud.logging;
from google.cloud.logging.handlers import CloudLoggingHandler;

_EXCHANGES_ALL = ["ascendex", "binance", "bitfinex", "bitget", "bybit", "bitrue", "gate", "hitbtc", "huobi", "kraken", "kucoin", "mxc", "okex", "poloniex", "probit", "coinbase", "coinex", "bitmart", "etherscan", "crypto", "cexio"];
# _EXCHANGES_ALL = ["ascendex", "binance", "bitget", "bitrue", "gate", "hitbtc", "huobi", "kraken", "kucoin", "mxc", "okex", "poloniex", "coinbase"];
# _EXCHANGES_ALL = ["ascendex", "huobi", "kraken", "mxc", "bitfinex"];
# _EXCHANGES_ALL = ["cexio"];

_DEFAULT_DB = 'balances';

def main(live=False, stats=False, database=None, core=None, exchanges=None, ignored=None, ip=None):
	logger_name = "deployer";
	if database is not None:
		logger_name += f"_{database}";
	
	formatter = logging.Formatter(fmt=f"%(levelname)s:[{logger_name}]:[%(asctime)s]: %(message)s");

	handler = logging.StreamHandler();
	handler.setFormatter(formatter);
	
	logging_client = google.cloud.logging.Client();
	logging_handler = CloudLoggingHandler(logging_client, name=logger_name);
	logging_handler.setFormatter(formatter);

	logger = logging.getLogger(logger_name);
	logger.setLevel(logging.INFO);
	logger.addHandler(handler);
	logger.addHandler(logging_handler);
	
	logger.info(f"Starting Deployer...");
	
	# with open("./config.json", "r+") as f:
		# config = json.load(f);
	
	modules_specified = bool(core or exchanges or ignored or ip);
	
	logger.info(f"control args: {core}, {exchanges}, {ignored}, {ip}");
	
	if not modules_specified: # no argument for specific modules only = full run
		core = True;
		exchanges = _EXCHANGES_ALL;
		ignored = [];
		ip = "127.0.0.1";
	else:
		if core is None: # set core to false if there are exchanges specified, but no core specified
			core = False;
		if ip is None:
			ip = "127.0.0.1";
	
	if ignored is not None:
		if exchanges is None:
			exchanges = _EXCHANGES_ALL;
		
		exchanges = [x for x in exchanges if x not in ignored];
	
	if exchanges is None:
		exchanges = [];
	
	processes = {};

	paths = {
		"core":"../module_core/module_core.py",
		"exchange":"../module_exchange/module_exchange_main.py",
		"monitor":"../module_monitor/module_monitor.py"
	}

	if core:
		core_args = [];
		logger.info(f"Deploying core...");
		
		if database is not None:
			core_args.append(f"-db={database}");
		else:
			core_args.append(f"-db={_DEFAULT_DB}");


		if live:
			core_args.append("-l");
		
		if stats:
			core_args.append("-s");
		
		cmd = ["python3", paths["core"], *core_args];
		logger.info(cmd);

		p = subprocess.Popen(cmd);
		if "core" not in processes:
			processes["core"] = [];

		processes["core"].append(p);

		logger.info(f"Deploying monitor...");
		cmd = ["python3", paths["monitor"]];
		p = subprocess.Popen(cmd);
		if "core" not in processes:
			processes["core"] = [];

		processes["core"].append(p);

	port = 42010;
	for exchange in exchanges:
		exchange_args = [f"-e={exchange}", f"-p={port}", f"-ip={ip}"]
		logger.info(f"Deploying exchange '{exchange}' on port {port}, connecting to core at '{ip}'...");
		port += 1;

		if database is not None:
			exchange_args.append(f"-db={database}");
		else:
			exchange_args.append(f"-db={_DEFAULT_DB}");

		cmd = ["python3", paths["exchange"], *exchange_args];
		logger.info(cmd);
		
		p = subprocess.Popen(cmd);
		if "exchange" not in processes:
			processes["exchange"] = [];
		
		processes["exchange"].append(p);
	
	try:
		while True:
			time.sleep(1);
	except:
		pass;
	
	for module,process_list in processes.items():
		for process in process_list:
			# os.kill(process.pid, signal.CTRL_C_EVENT);
			process.send_signal(signal.SIGTERM);
			time.sleep(3);
			process.wait();

if __name__ == "__main__":
	parser = argparse.ArgumentParser();
	parser.add_argument("-l", "--live", help="Sets the bot to live mode", action="store_true");
	parser.add_argument("-s", "--stats", help="Sets the bot to stats mode", action="store_true");
	parser.add_argument("-db", "--database", help="Change database");
	parser.add_argument("-c", "--core", help="Start core", action="store_true", default=None);
	parser.add_argument("-e", "--exchange", help="List of available exchanges", nargs="+");
	parser.add_argument("-i", "--ignore", help="List of ignored exchanges", nargs="+");
	parser.add_argument("-ip", "--ip", help="IP of a core to connect to");
	args = parser.parse_args();
	
	if args.exchange is not None:
		args.exchange = args.exchange[0].split(" ");
	
	if args.ignore is not None:
		args.ignore = args.ignore[0].split(" ");
	
	main(args.live, args.stats, args.database, args.core, args.exchange, args.ignore, args.ip);
