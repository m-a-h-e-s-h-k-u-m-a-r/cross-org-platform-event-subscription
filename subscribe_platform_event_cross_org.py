# subscribe_platform_event_cross_org.py
# Requirements:
#   pip install grpcio grpcio-tools requests avro fastavro
# Plus generated Salesforce Pub/Sub stub files:
#   pubsub_api_pb2.py
#   pubsub_api_pb2_grpc.py

import os
import json
import queue
import threading
import requests
import grpc
from fastavro import schemaless_reader
from io import BytesIO
from dotenv import load_dotenv


import pubsub_api_pb2
import pubsub_api_pb2_grpc

load_dotenv()

SRC_ACCESS_TOKEN = os.environ["SRC_SF_ACCESS_TOKEN"]
print(f"SRC_ACCESS_TOKEN: {SRC_ACCESS_TOKEN}")
SRC_INSTANCE_URL = os.environ["SRC_SF_INSTANCE_URL"]
print(f"SRC_INSTANCE_URL: {SRC_INSTANCE_URL}")
SRC_ORG_ID = os.environ["SRC_SF_ORG_ID"]

TGT_ACCESS_TOKEN = os.environ["TGT_SF_ACCESS_TOKEN"]
TGT_INSTANCE_URL = os.environ["TGT_SF_INSTANCE_URL"]

CHANNEL_NAME = "/event/Object_Sync__e"
API_VERSION = "v62.0"

latest_replay_id = None
fetch_queue = queue.Queue()


def auth_metadata():
    return (
        ("accesstoken", SRC_ACCESS_TOKEN),
        ("instanceurl", SRC_INSTANCE_URL),
        ("tenantid", SRC_ORG_ID),
    )


def fetch_request_stream():
    while True:
        req = fetch_queue.get()
        if req is None:
            break
        yield req


def request_events(topic_name, num_requested=1, replay_preset=pubsub_api_pb2.LATEST):
    req = pubsub_api_pb2.FetchRequest(
        topic_name=topic_name,
        replay_preset=replay_preset,
        num_requested=num_requested,
    )
    if latest_replay_id:
        req.replay_preset = pubsub_api_pb2.CUSTOM
        req.replay_id = latest_replay_id
    fetch_queue.put(req)


def get_schema_json(stub, schema_id):
    schema_req = pubsub_api_pb2.SchemaRequest(schema_id=schema_id)
    schema_res = stub.GetSchema(schema_req, metadata=auth_metadata())
    return json.loads(schema_res.schema_json)


def decode_event(avro_schema, payload_bytes):
    bio = BytesIO(payload_bytes)
    return schemaless_reader(bio, avro_schema)


def upsert_into_target_org(payload):
    source_key = payload.get("Source_Record_Id__c")
    if not source_key:
        return

    url = (
        f"{TGT_INSTANCE_URL}/services/data/{API_VERSION}/sobjects/"
        f"Target_Object__c/Source_Record_Id__c/{requests.utils.quote(source_key, safe='')}"
    )

    body = {
        "Field1__c": payload.get("Field1__c"),
        "Field2__c": payload.get("Field2__c"),
        "Field3__c": payload.get("Field3__c"),
        "Field4__c": payload.get("Field4__c"),
        "Field5__c": payload.get("Field5__c"),
    }

    response = requests.patch(
        url,
        headers={
            "Authorization": f"Bearer {TGT_ACCESS_TOKEN}",
            "Content-Type": "application/json",
        },
        json=body,
        timeout=30,
    )

    if response.status_code not in (200, 201, 204):
        raise Exception(f"Upsert failed: {response.status_code} {response.text}")

    print(f"Upserted into target org for source key {source_key}")


def subscribe():
    global latest_replay_id

    channel = grpc.secure_channel("api.pubsub.salesforce.com:7443", grpc.ssl_channel_credentials())
    stub = pubsub_api_pb2_grpc.PubSubStub(channel)

    request_events(CHANNEL_NAME, num_requested=1)

    schema_cache = {}

    for fetch_response in stub.Subscribe(fetch_request_stream(), metadata=auth_metadata()):
        events = fetch_response.events

        if not events:
            request_events(CHANNEL_NAME, num_requested=1)
            continue

        for event in events:
            latest_replay_id = event.replay_id

            schema_id = event.event.schema_id
            if schema_id not in schema_cache:
                schema_cache[schema_id] = get_schema_json(stub, schema_id)

            avro_schema = schema_cache[schema_id]
            payload = decode_event(avro_schema, event.event.payload)

            print("Received event payload:")
            print(json.dumps(payload, indent=2, default=str))

            try:
                upsert_into_target_org(payload)
            except Exception as exc:
                print(f"Target org upsert error: {exc}")

        request_events(CHANNEL_NAME, num_requested=1)


if __name__ == "__main__":
    subscribe()
