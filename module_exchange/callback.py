class Callback: # TODO: multiple callbacks per same type & action
	def __init__(self):
		self._callbacks = {};
	
	def addCallback(self, type, action, cb, pre=None):
		if type not in self._callbacks:
			self._callbacks[type] = {};
		
		if action not in self._callbacks[type]:
			self._callbacks[type][action] = {};
		
		self._callbacks[type][action] = {
			"cb":cb,
			"pre":pre
		}
	
	def removeCallback(self, type, action):
		if type not in self._callbacks:
			return -1;
		
		if action not in self._callbacks[type]:
			return -2;
		
		del self._callbacks[type][action];
		return 0;
	
	def call(self, type, action, data):
		cb = self._callbacks[type][action]; # TODO: catch exception?
		return cb["cb"](
			data if cb["pre"] is None else cb["pre"](data)
		);