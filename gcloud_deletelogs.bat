@echo off
setlocal enabledelayedexpansion

set /p dbname=Database name: 

set lognames=^
core ^
deployer ^
coinbase_module ^
bitget_module ^
ascendex_module ^
binance_module ^
bitrue_module ^
kucoin_module ^
gate_module ^
hitbtc_module ^
huobi_module ^
okex_module ^
bittrex_module ^
bitfinex_module ^
kraken_module ^
poloniex_module ^
indodax_module ^
mxc_module

if "%dbname%"=="" (
    set suffix=
) else (
    set suffix=_%dbname%
)

for %%l in (%lognames%) do (
    set log=%%l%suffix%
    call gcloud logging logs delete !log! -q
)

call gcloud logging logs delete monitor -q

PAUSE