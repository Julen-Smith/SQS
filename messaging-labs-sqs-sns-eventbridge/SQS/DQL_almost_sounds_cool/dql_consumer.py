import os, time, json, random, string, signal, sys
import boto3
from botocore.exceptions import ClientError
from botocore.config import Config

# === Config ===
ENDPOINT = os.getenv("SQS_ENDPOINT", "http://localstack:4566")
REGION   = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
AK       = os.getenv("AWS_ACCESS_KEY_ID", "test")
SK       = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
QUEUE_NAME = os.getenv("QUEUE_NAME","2-queue")     
QUEUE_URL= "http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/2-queue"
SEND_INTERVAL=1
BATCH_SIZE=10

sqs = boto3.client("sqs", region_name=REGION, endpoint_url=ENDPOINT, aws_access_key_id=AK, aws_secret_access_key=SK)


DLQ_NAME = f"{QUEUE_NAME}-dlq"
try:
    DLQ_URL = sqs.get_queue_url(QueueName=DLQ_NAME)['QueueUrl']
except ClientError:
    DLQ_URL = None  



def process(body, attributes, message_attributes):
    print("MSG:", body)

def consume_dql(queue_url, batch_size=10, wait_seconds=2, visibility_timeout=5, sleep_when_empty=1,simulate_failure=True, max_receive_count=3):
    print("Intento consumir a la DQL")
    resp = sqs.receive_message(QueueUrl=queue_url,MaxNumberOfMessages=batch_size,WaitTimeSeconds=wait_seconds,VisibilityTimeout=visibility_timeout,MessageAttributeNames=["All"],AttributeNames=["All"],)
    print(resp)
    print("Salgo de la DQL")

def consume(queue_url, batch_size=10, wait_seconds=2, visibility_timeout=5, sleep_when_empty=1,simulate_failure=True, max_receive_count=3):
    while True:
        print("Hago la llamada a la sqs")
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=batch_size,
            WaitTimeSeconds=wait_seconds,
            VisibilityTimeout=visibility_timeout,
            MessageAttributeNames=["All"],
            AttributeNames=["All"],
        )
        print("Se termina la llamada a la sqs")
        
        messages = resp.get("Messages", [])
        if not messages:
            print("No se han encontrado mensajes")
            continue

        entries_to_delete = []
        for m in messages:
            receipt = m["ReceiptHandle"]
            body = m["Body"]
            attrs = m.get("Attributes", {})
            mattrs = m.get("MessageAttributes", {})

            rc = int(attrs.get("ApproximateReceiveCount", "1"))
            print(f"ReceiveCount={rc} Body={body[:80]}...")

            try:
                process(body, attrs, mattrs)
                if simulate_failure:
                    print("Simulating failure: NOT deleting message (will be retried)")
                else:
                    entries_to_delete.append({"Id": m["MessageId"], "ReceiptHandle": receipt})
            except Exception as e:
                print("ERROR procesando:", e)

            if simulate_failure and rc >= max_receive_count:
                print("Reached maxReceiveCount threshold; waiting for visibility to expire so SQS can redrive to DLQ…")
                time.sleep(visibility_timeout + 2)
                return 



def main():
    
    print("Inicio de consumición")
    consume_dql(DLQ_URL)
    consume(QUEUE_URL)
    consume_dql(DLQ_URL)
    print("Final de la consumición")

if __name__ == "__main__":
    main()
