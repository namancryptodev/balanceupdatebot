import json;

# HTTP CALL ERRORS
# base exception class that can handle json error
class JSONException(Exception):
	def __init__(self, res):
		if type(res) == bytes:
			res = res.decode("utf-8");
		
		self.res = res;
	
	def __str__(self):
		if self.res is None: return "";
		if type(self.res) == str: return self.res;
		return json.dumps(self.res);
	
	def json(self):
		if self.res is None: return {};
		if type(self.res) == dict: return dict(self.res);
		try: return json.loads(self.res);
		except: return json.loads(self.res.replace("\'", "\""));

# base call error exception returned when no other exception suits the error, or an unknown error happens
class CallError(JSONException):
	pass;

# request was malformed, often due to a missing or invalid parameter
class BadRequestError(CallError):
	pass;

# request failed to authenticate (i.e. a valid api key was not included in request header)
class UnauthorizedError(CallError):
	pass;

# provided api key is not authorized to perform requested operation (i.e. attempting to trade with an api key not authorized to make trades)
class ForbiddenError(CallError):
	pass;

# requested resource does not exist
class NotFoundError(CallError):
	pass;

# request parameters were valid, but request failed due to an operational error (i.e. insufficient funds)
class OperationError(CallError):
	pass;

# too many requests hit API too quickly
class TooManyRequestsError(CallError):
	pass;

# service requested has not yet been implemented
class NotImplementedError(CallError):
	pass;

# request parameters were valid but request failed because resource is temporarily unavailable (i.e. currency is offline)
class ServiceUnavailableError(CallError):
	pass;

# successfully sent a message, but did not get a response within the timeout period - not necessarrily a failure operation; the execution status is UNKNOWN and could have been a success
class TimeoutError(CallError):
	pass;

class ERROR_MAPPING:
	MAPPING = {
		400:BadRequestError,
		401:UnauthorizedError,
		403:ForbiddenError,
		404:NotFoundError,
		409:OperationError,
		429:TooManyRequestsError,
		501:NotImplementedError,
		503:ServiceUnavailableError,
		504:TimeoutError
	};
	
	@staticmethod
	def __class_getitem__(key):
		return ERROR_MAPPING.MAPPING[key] if key in ERROR_MAPPING.MAPPING else CallError;
	

# EXCHANGE ERRORS
class NoDepositAddressError(JSONException):
	pass;

class DepositAddressRequestedError(JSONException):
	pass;

class GenerateDepositAddressError(JSONException):
	pass;

class ManualWithdrawRequiredError(JSONException):
	pass;

class InvalidDepositMethodError(JSONException):
	pass;

class FOKFailError(JSONException):
	pass;

class InvalidWithdrawalAddressError(JSONException):
	pass;


# UNISWAP ERRORS
class NoSymbolInfoError(Exception):
	pass;

class NoPrivateDataError(Exception):
	pass;

class UnconfirmedTransactionError(Exception):
	pass;

class FeeTooHighError(Exception):
	pass;