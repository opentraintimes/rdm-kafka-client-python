#!/usr/bin/env python3

import sys

from confluent_kafka import Consumer, KafkaError, KafkaException

# Set the following to the bootstrap server, username, password, consumer group and topic
# as shown for your product subscription within the RDM

BOOTSTRAP_SERVER = None
USERNAME = None
PASSWORD = None
CONSUMER_GROUP = None
TOPIC = None

conf = {
    'bootstrap.servers': BOOTSTRAP_SERVER,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': USERNAME,
    'sasl.password': PASSWORD,
    'group.id': CONSUMER_GROUP,
    'auto.offset.reset': 'earliest'
}

running = True

consumer = Consumer(conf)
consumer.subscribe([TOPIC])

while running:
    msg = consumer.poll(1.0)
    if msg is None: continue
    if msg.error():
        if msg.error().code() == KafkaError.PARTITION_EOF:
            sys.stderr.write('%% %s [%d] reached end at offset %d\n' %
                             (msg.topic(), msg.partition(), msg.offset()))
        elif msg.error():
            raise KafkaException(msg.error())
    else:
        print('==============================')
        print('Topic     : %s' % msg.topic())
        print('Partition : %s' % msg.partition())
        print('Offset    : %s' % msg.offset())
        print('Key       : %s' % msg.key())
        print('Value     : %s' % msg.value)
        print('==============================')
