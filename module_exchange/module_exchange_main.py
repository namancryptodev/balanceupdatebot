import time;
import json;
import argparse;
import importlib;
import logging;

from google.cloud import firestore;
import google.cloud.logging;
from google.cloud.logging.handlers import CloudLoggingHandler;

from module_exchange import ExchangeModule;

def main(exchange_name, ip, port, database=None):
	db = firestore.Client(database=database);
	
	exchange_name = exchange_name.lower();
	logger_name = exchange_name+"_module";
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

	exchange_doc_ref = db.collection("settings").document(exchange_name);
	exchange_doc = exchange_doc_ref.get();
	settings = exchange_doc.to_dict() if exchange_doc.exists else {};
	# if "private" not in settings:
		# logger.error(f"no private information, module shutting down...");
		# return;
	
	# if "key" not in settings["private"] or "secret" not in settings["private"]:
		# logger.error(f"no key/secret information, module shutting down...");
		# return;
	
	logger.info(f"Starting '{exchange_name.capitalize()}' exchange module, using database '{database or 'default'}'");
	
	exchange_class = getattr(importlib.import_module("exchanges"), exchange_name.capitalize());
	if exchange_name != "etherscan":
		exchange = exchange_class(info=settings.get("private", {}), logger=logger_name);
	else:
		exchange = exchange_class(database);
	
	# if exchange_name == "coinbase":
	# 	exchange.wallets = settings["wallet"];

	core = ExchangeModule(exchange, db=db, ip=ip, port=port, logger=logger_name);
	
	try:
		core.start();
		if exchange_name != "etherscan":
			exchange.startWS();
		exchange_doc_ref.on_snapshot(core.onSettingsUpdate);
		
		if "private" in settings:
			try:
				exchange.updateWallet();
				exchange.startPrivateWS();
			except Exception as e:
				logger.error(str(e));
				pass;

		if exchange_name == "etherscan":
					exchange.call_method_periodically(core, 10);
					 
		while True:
			time.sleep(0.1);
	
	except KeyboardInterrupt:
		print(exchange_name, "interrupt");
	except Exception as e:
		logger.error(str(e));
	
	core.stop();



if __name__ == "__main__":
	parser = argparse.ArgumentParser();
	parser.add_argument("-e", "--exchange", help="Exchange name to use");
	parser.add_argument("-p", "--port", help="Port number to use");
	parser.add_argument("-db", "--database", help="Change database");
	parser.add_argument("-ip", "--ip", help="Change core IP");
	args = parser.parse_args();
	
	if args.exchange is None:
		raise SystemExit("No 'exchange' argument specified");
	
	if args.port is None:
		raise SystemExit("No 'port' argument specified");
	
	if args.ip is None:
		args.ip = "127.0.0.1";
	
	main(args.exchange, args.ip, int(args.port), args.database);
