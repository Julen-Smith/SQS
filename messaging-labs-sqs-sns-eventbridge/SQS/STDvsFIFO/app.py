import os, time, json, random, string, signal, sys
import boto3
from botocore.exceptions import ClientError

# === Config ===
ENDPOINT = os.getenv("SQS_ENDPOINT", "http://localstack:4566")
REGION   = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
AK       = os.getenv("AWS_ACCESS_KEY_ID", "test")
SK       = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
QUEUE_NAME = os.getenv("QUEUE_NAME","pedidos-que-nunca-haria")     
QUEUE_URL= "http://sqs.us-east-1.localhost.localstack.cloud:4566/000000000000/pedidos-que-nunca-haria"
SEND_INTERVAL=1
BATCH_SIZE=10


running = True

#Creacion de la cola es idempotente, si ya existe nada devuelve la misma respuesta o eso parece
sqs = boto3.client("sqs", region_name=REGION, endpoint_url=ENDPOINT, aws_access_key_id=AK, aws_secret_access_key=SK)


#Creacion de cola estandar
resp = sqs.create_queue(QueueName=QUEUE_NAME)

#Settings de la cola
sqs.set_queue_attributes(QueueUrl=QUEUE_URL,Attributes={"VisibilityTimeout": "60"})
#Creacion de cola fifo
#resp = sqs.create_queue(QueueName="my-fifo-queue.fifo", Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true" })
QUEUE_URL=resp['QueueUrl']



def build_order():
    return {
        "order_id": f"ORD-{int(time.time())}-{rand_id(6)}",
        "user_id": f"user-{random.randint(1000,9999)}",
        "items": [{"sku":"ABC123", "qty": random.randint(1,3)}],
        "ts": int(time.time())
    }


def rand_id(n=8):
    return "".join(random.choices(string.ascii_lowercase+string.digits, k=n))


def send_batch(queue_url, batch_size):
    entries = []
    for _ in range(batch_size):
        order = build_order()
        entries.append({
            "Id": rand_id(),
            "MessageBody": json.dumps(order)
        })

    if batch_size == 1:
        resp = sqs.send_message(QueueUrl=queue_url, MessageBody=entries[0]["MessageBody"])
        print(f"[SENT] id={resp['MessageId']}")
    else:
        resp = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
        print(f"[BATCH] sent={len(resp.get('Successful', []))}, failed={len(resp.get('Failed', []))}")



def main():

    while running:
        batch_size = random.randint(1, 10)
        interval   = random.randint(1, 10)
        send_batch(QUEUE_URL, batch_size)
        time.sleep(interval)

if __name__ == "__main__":
    main()