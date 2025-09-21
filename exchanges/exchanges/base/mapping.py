class Mapping:
	def __init__(self):
		self.mapping_general_local = {};
		self.mapping_local_general = {};
	
	def addMapping(self, general, local):
		if general is None or local is None: return False;
		
		self.mapping_general_local[general] = local;
		self.mapping_local_general[local] = general;
		return True;
	
	def removeMapping(self, general=None, local=None):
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
	
	def removeAllMappings(self):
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