# 
import requests;
import logging;
import time;
import threading

from .base.exceptions import *;
import google.cloud.logging;
from google.cloud.logging.handlers import CloudLoggingHandler;
from google.cloud import firestore;


ETH_ADDRESS = {
    "pvt0xae": {
        "address": "0xae61212Fb031EBad27975BDDb4dC56CA63248207"
    },
    "pvt0x47": {
        "address": "0x4780771332669e51f8bE04581c46e2309ba61f54"
    }
}

TRX_ADDRESS = {
    "pvttrx": {
        "address": "TFC31Jq2eHcsM8fHJifHeXb8VUsQoEXghR"
    }
}

TRX_API_KEY = "9774e4e1-fb7d-45cb-92da-eaed5eb9531f"
ETH_API_KEY = "EK-d7tZn-tRvrsQN-YGf3b"
DB_NAME = "balances";


def find_symbol_value(arr, symbol):
        for obj in arr:
            if obj["symbol"] == symbol:
                return obj
        return None


class Etherscan():
    def main(self, ex_module):
        self.info("Private Wallet updateWallet() call");

        for key, value in ETH_ADDRESS.items():
            new_wallets = self.getWallets(value['address']);

            # if new_wallets == self.wallets[key]:
            #     return;

            self.wallets[key] = new_wallets;

            ex_module.saveWalletBalanceCallback(key, self.wallets[key])
            self.info(f"{key} Wallet updated: {self.wallets[key]}");
            time.sleep(2)

        for key, value in TRX_ADDRESS.items():
            new_wallets = self.getTrxWallets(value['address']);

            # if new_wallets == self.wallets[key]:
            #     return;

            self.wallets[key] = new_wallets;

            ex_module.saveWalletBalanceCallback(key, self.wallets[key])
            self.info(f"{key} Wallet updated: {self.wallets[key]}");
            time.sleep(2)

    def get(self, path, params=None):
        res = requests.get(self.url+path, params=params);

        if res.status_code == 200:
            return res.json();

        raise ERROR_MAPPING[res.status_code](res.content);

    def post(self, path, params=None):
        res = requests.post(self.url+path, data=params);

        if res.status_code == 200:
            return res.json();
            
        raise ERROR_MAPPING[res.status_code](res.content);

    def call(self, url, path ,params=None, headers = None, _type="GET"):
        _type = _type.upper();
        if params is None: params = {};
        if headers is None: headers = {};

        if _type == "GET":
            res = requests.get(url+path, params=params, headers=headers);

        else:
            raise BadRequestError("invalid request type");

        if res.status_code == 200:
            return res.json();

        raise ERROR_MAPPING[res.status_code](res.content);

    def getWallets(self, address):
        self.info("Etherscan getWallets() call");

        params = {
			"apiKey": ETH_API_KEY
		};

        try:
            res = self.call(self.ethUrl, "/getAddressInfo/"+address, params);
        except CallError as ce:
            self.error(f"\tcall fail: {str(ce)}");
            raise;

        # self.info('Etherscan Balance :', res);
        return self.formatEtherscanData(res);

    def getTrxWallets(self, address):
        self.info("Trx getWallets() call");

        params = {
			"address": address
		};

        headers ={
            "TRON-PRO-API-KEY": TRX_API_KEY
        }

        try:
            res = self.call(self.trxUrl, "/api/account/tokens", params, headers);
        except CallError as ce:
            self.error(f"\tcall fail: {str(ce)}");
            raise;

        # self.info('Trc Balance :', res);
        return self.formatTrxData(res);


    def formatEtherscanData(self, data):
        tokensData = data['tokens'];

        # Convert data to the desired format
        result_etherscan_data = [
            {
                "symbol": item["tokenInfo"]["symbol"],
                "balance": int(item["balance"]) / (10 ** int(item["tokenInfo"]["decimals"]))
            }
            for item in tokensData
            if "price" in item["tokenInfo"] and item["tokenInfo"]["price"] is not False
        ]

        eth_symbol ="ETH";
        wthEth = find_symbol_value( result_etherscan_data, "WETH");
        if wthEth is not None:
            eth_balance = data["ETH"]["balance"] + wthEth["balance"];
        else :
            eth_balance = data["ETH"]["balance"];
        

        result_etherscan_data.append({
            "symbol": eth_symbol,
            "balance": eth_balance
        });

        self.info('formatted Etherscan Balance :', result_etherscan_data);

        result_dict = {item["symbol"]: item["balance"] for item in result_etherscan_data}

        return result_dict;

    def formatTrxData(self, data):
        tokensData = data['data'];

        # Convert data to the desired format
        result_trx_data = [
            {
                "symbol": item["tokenAbbr"],
                "balance": item["quantity"]
                           # / (10 ** int(item["tokenDecimal"]))
            }
            for item in tokensData
            if "amountInUsd" in item and item["amountInUsd"] > 10
        ]

        self.info('formatted trx Balance :', result_trx_data);

        result_dict = {item["symbol"]: item["balance"] for item in result_trx_data}

        return result_dict;

    def info(self, *args, **kwargs):
        msg = " ".join([str(x) for x in args]);
        self._logger.info(msg);

    def error(self, *args, **kwargs):
        msg = " ".join([str(x) for x in args]);
        self._logger.error(msg);

    def warning(self, *args, **kwargs):
        msg = " ".join([str(x) for x in args]);
        self._logger.warning(msg);

    def debug(self, *args, **kwargs):
        msg = " ".join([str(x) for x in args]);
        self._logger.debug(msg);

    def saveWalletBalance(self, exchange, balance):
            self.info(f"save {exchange} WalletBalance in balances collection: {balance}");
            time.sleep(1);
            col_ref = self._db.collection("balances").get();

            exchange_doc_ref = self._db.collection("balances").document(exchange);
            exchange_doc = exchange_doc_ref.get();

            if not exchange_doc.exists:
                col_ref.append({exchange: {}}); # create instead of set?

            doc_ref = self._db.collection("balances").document(exchange);
            doc = doc_ref.get();

            if doc.exists:
                doc_ref.update({"wallet_balance":{k:str(v) for k,v in balance.items()}});
            else:
                doc_ref.create({"wallet_balance":{k:str(v) for k,v in balance.items()}});

    def call_method_periodically(self, ex_module, interval):
        def run():
            while True:
                self.main(ex_module);
                time.sleep(interval)

        # Create and start a new thread to run the method periodically
        thread = threading.Thread(target=run)
        thread.daemon = True  # This ensures the thread will exit when the main program exits
        thread.start()

        try:
            while True:
                time.sleep(1)  # Keep the main program running
        except KeyboardInterrupt:
            print("Program interrupted by user")

    def __init__(self, database=None):
        self.ethUrl = 'https://api.ethplorer.io';
        self.trxUrl = 'https://apilist.tronscanapi.com';
        self.exchange_name = "Etherscan".lower();
        self.wallets= {};
        for key in ETH_ADDRESS.keys():
            self.wallets[key] = [];
        for key in TRX_ADDRESS.keys():
            self.wallets[key] = [];
        if database is None:
            database = DB_NAME;
        self._db = firestore.Client(database);

        logger_name = self.exchange_name+"_module";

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

        self._logger = logging.getLogger(logger_name);

        # self.call_method_periodically(10);

        self.info("Etherscan Init completed");


