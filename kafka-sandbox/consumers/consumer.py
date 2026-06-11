from confluent_kafka import Consumer, KafkaError, KafkaException
from concurrent.futures import ThreadPoolExecutor
import threading

# class PartitionedConsumer:
#     """ Thread per partition pattern for High-Volume Python Consumer

#     Batch consumption over message by message reduces the commit overhead by orders of magnitude
#     Async commits after batch processing: throughput optimization, requires idempotent downstream writes
#     Poll loop owns the thread: never call consumer.poll() from multiple threads, which is not thread safe.
#     Separate processing threads: offload CPU-bound work to thread pool, keep poll loop non-blocking and responsive to shutdowns.
#     """

#     def __init__(self, config, topic, num_workers=8):
#         self.config = config
#         self.topic = topic
#         self.num_wokers = num_workers
#         self.executor = ThreadPoolExecutor(max_workers=num_workers)
#         self._shutdown = threading.Event()

#         def process_batch(self, messages):
#             for msg in messages:
#                 pass

#         def consume(self):
#             consumer = Consumer(self.config)
#             consumer.subscribe([self.topic])

#             batch = []
#             batch_size = 500

#             while not self._shutdown.is_set():

#                 msg = consumer.poll(1.0)
#                 if msg is None:
#                     continue
#                 if msg.error():
#                     if msg.error().code() == KafkaError._PARTITION_EOF:
#                         continue
#                     raise KafkaException(msg.error())

#                 batch.append(msg)

#                 if len(batch) >= batch_size:
#                     self.executor.submit(self.process_batch, batch.copy())
#                     batch.clear()
#                     consumer.commit(asynchronous=True)
