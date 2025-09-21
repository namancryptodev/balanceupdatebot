class Mapped:
	def __init__(self):
		self.symbol_mapping = {};
		self.channel_mapping = {};
		self.mapping_general_local = {};
		self.mapping_local_general = {};
	
	## CHANNEL MAPPINGS
	def addChannelMapping(self, channel, symbol):
		if channel is None or symbol is None: return False;
		
		self.channel_mapping[channel] = symbol;
		self.symbol_mapping[symbol] = channel;
		return True;
	
	def removeChannelMapping(self, channel=None, symbol=None):
		if channel is not None:
			symbol = self.getSymbol(channel);
		elif symbol is not None:
			channel = self.getChannel(symbol);
		
		if channel is None or symbol is None:
			return False;
		
		if channel not in self.channel_mapping or symbol not in self.symbol_mapping:
			return False;
		
		del self.channel_mapping[channel];
		del self.symbol_mapping[symbol];
		return True;
	
	def removeAllChannelMappings(self):
		self.channel_mapping = {};
		self.symbol_mapping = {};
	
	def getSymbol(self, channel):
		if channel is None: return None;
		
		if channel in self.channel_mapping:
			return self.channel_mapping[channel];
		
		if channel in self.symbol_mapping:
			return channel;
		
		return None;
	
	def getChannel(self, symbol):
		if symbol is None: return None;
		
		if symbol in self.symbol_mapping:
			return self.symbol_mapping[symbol];
		
		if symbol in self.channel_mapping:
			return symbol;
		
		return None;
	
	## SYMBOL MAPPINGS
	def addSymbolMapping(self, general, local):
		if general is None or local is None: return False;
		
		self.mapping_general_local[general] = local;
		self.mapping_local_general[local] = general;
		return True;
	
	def removeSymbolMapping(self, general=None, local=None):
		if general is not None:
			local = self.getLocalSymbol(general);
		elif local is not None:
			general = self.getGeneralSymbol(local);
		
		if general is None or local is None:
			return False;
		
		if general not in self.mapping_general_local or local not in self.mapping_local_general:
			return False;
		
		del self.mapping_general_local[general];
		del self.mapping_local_general[local];
		return True;
	
	def removeAllSymbolMappings(self):
		self.mapping_general_local = {};
		self.mapping_local_general = {};
	
	def getLocalSymbol(self, general):
		if general is None: return None;
		
		if general in self.mapping_general_local:
			return self.mapping_general_local[general];
		
		if general in self.mapping_local_general:
			return general;
		
		return None;
	
	def getGeneralSymbol(self, local):
		if local is None: return None;
		
		if local in self.mapping_local_general:
			return self.mapping_local_general[local];
		
		if local in self.mapping_general_local:
			return local;
		
		return None;