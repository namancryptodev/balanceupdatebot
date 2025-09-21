import time;
from datetime import datetime;
from threading import Lock;
import logging;
logging.basicConfig(level=logging.INFO);

class Logged:
	def __init__(self, file_name, logger=None):
		self.log_name = file_name;
		self.log_buffer = [];
		self.log_lock = Lock();
		self.logger = logger;
	
	def get_log_name(self):
		return self.log_name.replace("./", "");
	
	def get_log_buffer(self):
		with self.log_lock:
			self.log_buffer.append("");
			buffer = "\n".join(self.log_buffer);
			self.log_buffer = [];
			
			return buffer;
	
	def log(self, *args):
		with self.log_lock:
			args = list(args);
			
			if len(args) == 0:
				self.log_buffer.append("");
				return;
			
			dt = datetime.utcnow();
			log_time = dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3];
			args.insert(0, f"[{log_time}]");
			
			s = " ".join(map(str, args))
			self.log_buffer.append(s);
			
			l = logging if self.logger is None else self.logger;
			l.info(f"{s}");