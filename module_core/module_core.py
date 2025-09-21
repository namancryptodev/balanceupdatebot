import time;
import logging;
import signal;
import argparse;
import traceback

import google.cloud.logging;
from google.cloud import firestore;
from google.cloud.logging.handlers import CloudLoggingHandler;

from core import Core, CoreConnection;

class GracefulDeath:
	def __init__(self):
		self.running = True;
		signal.signal(signal.SIGINT, self.death);
	
	def death(self, *args):
		self.running = False;

def main(live=False, stats=False, database=None):
	logger_name = "core";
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
	
	logger.info(f"Starting core module, using database '{database or 'default'}'...");
	
	db = firestore.Client(database=database) if database is not None else firestore.Client();
	
	try:
		core_doc_ref = db.collection("settings").document("core");
		core_doc = core_doc_ref.get();
		settings = core_doc.to_dict() if core_doc.exists else {};
		
		pushover_doc_ref = db.collection("settings").document("pushover");
		pushover_doc = pushover_doc_ref.get();
		pushover_settings = pushover_doc.to_dict() if pushover_doc.exists else {};
	except Exception as e:
		logger.error(str(e));
		logger.error(traceback.format_exc());
		exit();
	
	if not stats:
		from strategies.strategy_arbitrage import Strategy;
	else:
		# from strategies.strategy_stats import Strategy;
		# from strategies.strategy_arbitrage_new import Strategy;
		from strategies.strategy_arbi_solo import Strategy;
	
	try:
		strategy = Strategy(live);
	except Exception as e:
		logger.error(f"Failed to create strategy object: {str(e)}");
		logger.error(traceback.format_exc());
		exit();

	try:
		core = Core(strategy=strategy, db=db, settings=settings, pushover=pushover_settings, logger=logger_name);
	except Exception as e:
		logger.error(f"Failed to start core: {str(e)}");
		logger.error(traceback.format_exc());
		exit();

	gd = GracefulDeath();
	# signal.signal(signal.SIGINT, signal.default_int_handler)
	try:
		core.start();
		logger.info("Core started");
		
		core_doc_ref.on_snapshot(core.onSettingsUpdate);
		pushover_doc_ref.on_snapshot(core.onPushoverUpdate);
	
		while gd.running:
			time.sleep(5);
		
	except KeyboardInterrupt:
		pass;
	except Exception as e:
		print(str(e));
	
	core.stop();

	time.sleep(15);

if __name__ == "__main__":
	parser = argparse.ArgumentParser();
	parser.add_argument("-l", "--live", help="Sets the bot to live arbitrage mode", action="store_true");
	parser.add_argument("-s", "--stats", help="Sets the bot to stats mode", action="store_true");
	parser.add_argument("-db", "--database", help="Change database");
	args = parser.parse_args();
	
	main(args.live, args.stats, args.database);