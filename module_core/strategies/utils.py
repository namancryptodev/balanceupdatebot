from decimal import Decimal;
import math;

def calculateArbitrage(asks, bids, min_diff=Decimal("0.005"), min_profit=Decimal("0.05"), maximum_amount=Decimal(math.inf), quote_available=Decimal(math.inf), tokens_available=Decimal(math.inf)):
	min_diff = (1 + Decimal(min_diff));
	
	# quote_available = Decimal(str(quote_available));
	# tokens_available = Decimal(str(tokens_available))
	
	buy_price = None;
	sell_price = None;
	buy_cost = Decimal();
	sell_cost = Decimal();
	tokens_sold = Decimal();
	
	while len(asks) > 0 and len(bids) > 0 and quote_available > Decimal() and tokens_available > Decimal() and tokens_sold < maximum_amount:
		while len(asks) > 0 and asks[0][1] <= 0:
			del asks[0];
		
		while len(bids) > 0 and bids[0][1] <= 0:
			del bids[0];
		
		if len(asks) == 0 or len(bids) == 0:
			break;
		
		if bids[0][0]/asks[0][0] < min_diff:
			break;
		
		ask = asks[0];
		bid = bids[0];
		
		step_max = quote_available/ask[0];
		step = min(ask[1], bid[1], step_max, tokens_available, maximum_amount-tokens_sold);
		
		cost_buy = step*ask[0];
		cost_sell = step*bid[0];
		
		buy_cost += cost_buy;
		sell_cost += cost_sell;
		
		buy_price = ask[0];
		sell_price = bid[0];
		
		quote_available -= cost_buy;
		tokens_available -= step;
		tokens_sold += step;
		
		ask[1] -= step;
		bid[1] -= step;
		
	
	profit = sell_cost - buy_cost;
	
	if profit < min_profit:
		return None;
	
	if sell_price is None or buy_price is None:
		return None;
	
	return {
		"amount":tokens_sold,
		"buy_price":buy_price,
		"sell_price":sell_price,
		"buy_cost":buy_cost,
		"sell_cost":sell_cost,
		"profit":profit
	};


def worker(data):
	orderbooks = data["orderbooks"];
	wallets = data["wallets"];
	settings = data["settings"];
	symbol = data["symbol"];
	# core = data["core"];
	
	exchanges = list(orderbooks.keys());
	token,quote = symbol.split("-");
	order_info = None;
	
	# BUY on exchange 0
	try: quote_amount = wallets[exchanges[0]][quote];
	except: quote_amount = None;
	
	try: token_amount = wallets[exchanges[1]][token];
	except: token_amount = None;
	
	if quote_amount is not None and token_amount is not None and quote_amount > Decimal() and token_amount > Decimal():
		asks = orderbooks[exchanges[0]]["asks"];
		bids = orderbooks[exchanges[1]]["bids"];
		
		settings["quote_available"] = quote_amount;
		settings["tokens_available"] = token_amount;
		
		try:
			# core.debug(f"Calculating arbitrage of {symbol} between {exchange} and {_ex}");
			order_info = calculateArbitrage(asks, bids, **settings);
		except Exception as e:
			# core.error(f"Error while calculating BUY arbitrage; {str(e)}");
			# core.error(traceback.format_exc());
			order_info = None;
		
		if order_info is not None:
			order_info["buy"] = exchanges[0];
			order_info["sell"] = exchanges[1];
			return order_info;
	
	# BUY on exchange 1
	try: quote_amount = wallets[exchanges[1]][quote];
	except: quote_amount = None;
	
	try: token_amount = wallets[exchanges[0]][token];
	except: token_amount = None;
	
	if quote_amount is not None and token_amount is not None and quote_amount > Decimal() and token_amount > Decimal():
		asks = orderbooks[exchanges[1]]["asks"];
		bids = orderbooks[exchanges[0]]["bids"];
		
		settings["quote_available"] = quote_amount;
		settings["tokens_available"] = token_amount;
		
		try:
			# core.debug(f"Calculating arbitrage of {symbol} between {_ex} and {exchange}");
			order_info = calculateArbitrage(asks, bids, **settings);
		except Exception as e:
			# core.error(f"Error while calculating SELL arbitrage; {str(e)}");
			# core.error(traceback.format_exc());
			order_info = None;
		
		if order_info is not None:
			order_info["buy"] = exchanges[1];
			order_info["sell"] = exchanges[0];
	
	return order_info;