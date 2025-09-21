import logging;

class DefaultLogger:
	def __init__(self, format=None, handler=None, level=None, logger=None):
		self.logger = logging.getLogger(__name__) if logger is None else logger;
		
		if not self.logger.hasHandlers(): # basic init
			formatter = logging.Formatter(fmt=f"%(levelname)s:[%(asctime)s]: %(message)s" if format is None else format);

			handler = logging.StreamHandler() if handler is None else handler;
			handler.setFormatter(formatter);

			self.logger.setLevel(logging.DEBUG if level is None else level);
			self.logger.addHandler(handler);
	
	def info(self, *args, **kwargs):
		self.logger.info(*args, **kwargs);
	
	def warning(self, *args, **kwargs):
		self.logger.warning(*args, **kwargs);
	
	def error(self, *args, **kwargs):
		self.logger.error(*args, **kwargs);
	
	def debug(self, *args, **kwargs):
		self.logger.debug(*args, **kwargs);