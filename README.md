# SQS [✅]

## Checklist

- [x]  Crear una **cola Standard** y otra **FIFO**, enviar mensajes y ver la diferencia en el orden.
- [x]  Configurar **Visibility Timeout** → enviar un mensaje, no procesarlo, y comprobar que vuelve a estar visible.

- [x]  Hacer un **Long Polling** con el SDK/CLI y ver cómo se comporta frente al Short Polling.
- [x]  Montar una **DLQ (Dead Letter Queue)** y forzar mensajes fallidos hasta que caigan allí.
- [x]  Conectar **SQS → Lambda** y procesar mensajes automáticamente.
- [x]  Repasar y editar
- [x]  Preparar repositorio

## Desglose

### Crear una **cola Standard** y otra **FIFO**, enviar mensajes y ver la diferencia en el orden.

Standard QUEUE

![alt text](explanatory_drawings/stdque.png)


FIFO QUEUE

![alt text](explanatory_drawings/fifo.png)

Esta todo en el ejemplo STDvsFIFO repositorio

```python
#Creacion de cola estandar
resp = sqs.create_queue(QueueName=QUEUE_NAME)
#Creacion de cola fifo
resp = sqs.create_queue(QueueName="my-fifo-queue.fifo", Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true" })
```

### Configurar **Visibility Timeout** → enviar un mensaje, no procesarlo, y comprobar que vuelve a estar visible.

### Process Happy Pad

![consumption_happy_path.png](explanatory_drawings/consumption_happy_path.png)

```python
#Settings de la cola
sqs.set_queue_attributes(QueueUrl=QUEUE_URL,Attributes={"VisibilityTimeout": "60"})
```

### Process Visibility Path

![consumption_happy_path.png](explanatory_drawings/vtimeout.png)

### Dead Letter Queue path

![alt text](explanatory_drawings/dlq.png)

In the screenshot we can see the example of how Visibility Works

![alt text](explanatory_drawings/consume.png)

Also the example is setted at the VisibilityTimeout folder.

### Hacer un **Long Polling** con el SDK/CLI y ver cómo se comporta frente al Short Polling.
Short polling

![alt text](explanatory_drawings/shortvslongpollingshort.png)

![alt text](explanatory_drawings/shotvslongpollinglong.png)

### Montar una **DLQ (Dead Letter Queue)** y forzar mensajes fallidos hasta que caigan allí.

```
#Creacion de cola estandar
resp = sqs.create_queue(QueueName=QUEUE_NAME)
QUEUE_URL=resp['QueueUrl']
#Settings de la cola
sqs.set_queue_attributes(QueueUrl=QUEUE_URL,Attributes={"VisibilityTimeout": "60"})
#Creacion de la dql asociada
dlq_name = f"{QUEUE_NAME}-dlq"
dlq_resp = sqs.create_queue(QueueName=dlq_name, Attributes={"MessageRetentionPeriod": str(14*24*60*60)})

DLQ_URL = dlq_resp["QueueUrl"]
DLQ_ARN = sqs.get_queue_attributes(QueueUrl=DLQ_URL,AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

#SQS necesita el ARN de la DLQ para enlazarla. Asociamos la dql a la original
sqs.set_queue_attributes(QueueUrl=QUEUE_URL,Attributes={"VisibilityTimeout": "60","RedrivePolicy": json.dumps({"deadLetterTargetArn": DLQ_ARN,"maxReceiveCount": "3" })}) #El long polling es por defecto
```

Luego con los ejemplos de dlq_consumer y dlq_producer dentro de la carpeta DLQ_almost_sounds_cool se puede ver la generación de una cola asociada a un dlq junto a un mensaje y a su vez un script que genera los reintentos necesarios para que este mensaje de fallo y termine en la dlq y se pueda consumir

```python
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
```

```python
def main():
    
    print("Inicio de consumición")
    consume_dql(DLQ_URL)
    consume(QUEUE_URL)
    consume_dql(DLQ_URL)
    print("Final de la consumición")
```

### Conectar **SQS → Lambda** y procesar mensajes automáticamente.

Lo importante de eso es saber que :

*“SQS puede invocar Lambdas automáticamente, AWS gestiona el polling.”*

*“Si Lambda procesa bien, el mensaje se borra; si falla, reintentos y luego DLQ.”*

*“Best practice: ajustar VisibilityTimeout y usar partial batch response.”*

![alt text](explanatory_drawings/lambdavssqs.png)
