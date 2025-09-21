import math;
from decimal import Decimal;

def calculateArbitrage(asks, bids, min_diff=Decimal("0.001"), min_profit=Decimal(), maximum_amount=Decimal(math.inf), quote_available=Decimal(math.inf), tokens_available=Decimal(math.inf)):
	min_diff = Decimal(str(1 + Decimal(min_diff)));
	
	quote_available = Decimal(str(quote_available));
	tokens_available = Decimal(str(tokens_available))
	
	buy_price = None;
	sell_price = None;
	buy_cost = Decimal();
	sell_cost = Decimal();
	tokens_sold = Decimal();
	
	asks_str = "\r\n\t\t\t".join([str([str(y) for y in x]) for x in asks[:5][::-1]]);
	bids_str = "\r\n\t\t\t".join([str([str(y) for y in x]) for x in bids[:5]]);
	
	_log_str = f"\r\n\t\t\t{asks_str}\r\n\t\t\t-------------\r\n\t\t\t{bids_str}";
	print(_log_str);
	
	# bid > ask
	_logged = False;
	while len(asks) > 0 and len(bids) > 0 and quote_available > Decimal() and tokens_available > Decimal() and tokens_sold < maximum_amount:
		while len(asks) > 0 and asks[0][1] <= 0:
			del asks[0];
		
		while len(bids) > 0 and bids[0][1] <= 0:
			del bids[0];
		
		if len(asks) == 0 or len(bids) == 0:
			break;
		
		if not _logged:
			print(f"diff {round(bids[0][0]/asks[0][0], 4)}");
			_logged = True;
		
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