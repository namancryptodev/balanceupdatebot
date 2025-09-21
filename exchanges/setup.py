from setuptools import setup

setup(name="crypto-exchanges",
	version="0.1",
	description="Crypto Exchanges library",
	url="",
	author="Juraj Kontul",
	author_email="juraj.kontul@gmail.com",
	license="MIT",
	packages=["exchanges"],
	install_requires=[
		"requests>=2.24.0, <3",
		"websocket-client==0.57.0",
		"signalr-client-threads==0.0.12",
		"python-socketio==5.3.0",
		"sortedcontainers==2.4.0",
		"PyJWT==2.8.0",
		"cryptography==42.0.5"
	],
	zip_safe=False)