import requests;
import time;
from threading import Thread, Lock;

class Pushover:
	def __init__(self, user, token):
		self.user = user;
		self.token = token;
		
		self._queue = [];
		self._lock = Lock();
		self._thread = Thread(target=self._main);
		self._thread.daemon = True;
		self._thread.start();
	
	def _main(self):
		while True:
			try:
				time.sleep(1);
				
				with self._lock:
					if len(self._queue) == 0:
						continue;
					
					queue = self._queue;
					self._queue = [];
				
				for msg in queue:
					self._push(*msg);
					
			except:
				pass;
	
	def _push(self, title, message, priority):
		params = {
			"token":self.token,
			"user":self.user,
			"title":title,
			"message":message,
			"priority":priority
		}
		
		res = requests.post("https://api.pushover.net/1/messages.json", data=params);
		if res.status_code == 200:
			return {"success":True};
		
		res = res.json();
		return {"success":"False", "result":res["status"]};
	
	def push(self, title, message, priority=0):
		if self.user == "" or self.token == "":
			return {"success":False, "result":"No user or token specified"};
		
		with self._lock:
			self._queue.append((title, message, priority));
	