import time;
import logging;
import signal;
import argparse;
import traceback;
import requests;

import zmq;

from googleapiclient import discovery;
from google.auth import compute_engine;

import google.cloud.logging;
from google.cloud.logging.handlers import CloudLoggingHandler;

def main(live=False, stats=False, database=None):
	formatter = logging.Formatter(fmt=f"%(levelname)s:[monitor]:[%(asctime)s]: %(message)s");
	
	handler = logging.StreamHandler();
	handler.setFormatter(formatter);
	
	logging_client = google.cloud.logging.Client();
	logging_handler = CloudLoggingHandler(logging_client, name="monitor");
	logging_handler.setFormatter(formatter);
	
	logger = logging.getLogger("monitor");
	logger.setLevel(logging.INFO);
	logger.addHandler(handler);
	logger.addHandler(logging_handler);
	
	logger.info("Monitor started...");
	
	context = zmq.Context();
	poller = zmq.Poller();
	
	socket_core = context.socket(zmq.PUSH);
	socket_core.connect(f"tcp://127.0.0.1:42000");
	
	socket_tasks = context.socket(zmq.REP);
	socket_tasks.bind(f"tcp://127.0.0.1:42050");
	poller.register(socket_tasks, zmq.POLLIN);
	
	logger.info("Sockets created...");
	
	data = { # ping core
		"type":"internal",
		"action":"heartbeat",
		"data":{
			"port":42050
		}
	}
	
	socket_core.send_json(data);
	
	logger.info("Waiting for heartbeat...");
	
	socks = dict(poller.poll(10000));
	if socket_tasks in socks:
		res = socket_tasks.recv_json();
		socket_tasks.send_json({"result":0});
		
		poller.unregister(socket_tasks);
		socket_core.close();
		socket_tasks.close();
		logger.info("Heartbeat received, exiting");
		return;
	
	logger.info("heartbeat not received, restarting...");
	poller.unregister(socket_tasks);
	socket_core.close();
	socket_tasks.close();
	
	credentials = compute_engine.Credentials();
	compute = discovery.build("compute", "v1", credentials=credentials);
	
	metadata_name_url = "http://metadata/computeMetadata/v1/instance/name";
	metadata_project_url = "http://metadata/computeMetadata/v1/project/project-id"
	metadata_zone_url = "http://metadata/computeMetadata/v1/instance/zone"
	headers = {"Metadata-Flavor": "Google"}
	
	response = requests.get(metadata_name_url, headers=headers);
	instance_name = response.text;
	
	response = requests.get(metadata_project_url, headers=headers);
	instance_project = response.text;
	
	response = requests.get(metadata_zone_url, headers=headers);
	instance_zone = response.text.split("/")[-1];
	
	logger.info(f"{instance_name}, {instance_project}, {instance_zone}");
	
	compute.instances().reset(project=instance_project, zone=instance_zone, instance=instance_name).execute()
	

if __name__ == "__main__":
	main();