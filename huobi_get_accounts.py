from exchanges import Huobi

def main():
	settings = {
		"key":"",
		"secret":""
	};
	
	huobi = Huobi(settings);
	
	print(huobi.getAccounts());

if __name__ == "__main__":
	main();