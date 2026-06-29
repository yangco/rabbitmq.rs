#!/usr/bin/env python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host='localhost', port=5672))
channel = connection.channel()

channel.queue_declare(queue='hello', durable=True, arguments={'x-queue-type': 'quorum'})

# for i in range(100000):
channel.basic_publish(exchange='', routing_key='hello', body=f'Hello World!')
print(" [x] Sent 'Hello World!'")
connection.close()