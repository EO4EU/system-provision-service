import logging
import time
from threading import Event, Thread, current_thread
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError
from confluent_kafka import Consumer, KafkaException
from typing import List, Callable

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def handler_wrapper(handler: Callable[[str], None], decoded_msg: str):
    handler(decoded_msg)

class KafkaConsumer:
    def __init__(self, topics: List[str], config: dict, handler: Callable[[str], None], max_workers: int = 5,
                 task_timeout: int = 240, cleanup_interval: int = 300):
        self.consumer = Consumer(config)
        self.topics = topics
        self.handler = handler
        self.stop_event = Event()
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
        self.future_to_msg = {}
        self.task_timeout = task_timeout
        self.cleanup_interval = cleanup_interval

    def consume(self):
        try:
            self.consumer.subscribe(self.topics)
            last_cleanup = time.time()
            while not self.stop_event.is_set():
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    logger.error(f"Error in message: {msg.error()}")
                    continue
                else:
                    decoded_msg = msg.value().decode("utf-8")
                    logger.info(f"New message received: {decoded_msg} from topic {msg.topic()}")
                    future = self.executor.submit(handler_wrapper, self.handler, decoded_msg)
                    self.future_to_msg[future] = decoded_msg

                current_time = time.time()
                if current_time - last_cleanup >= self.cleanup_interval:
                    self.cleanup_futures()
                    last_cleanup = current_time

        except KafkaException as e:
            logger.error(f"Kafka exception: {str(e)}")
        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}")

    def cleanup_futures(self):
        done_futures = []
        for future in as_completed(self.future_to_msg, timeout=self.task_timeout):
            try:
                result = future.result(timeout=self.task_timeout)  # Timeout to prevent blocking indefinitely
            except TimeoutError:
                logger.error(f"Task handling message {self.future_to_msg[future]} timed out.")
                future.cancel()
            except Exception as e:
                logger.error(f"Error handling message: {self.future_to_msg[future]} - {str(e)}")
            finally:
                done_futures.append(future)

        # Remove completed or cancelled futures
        for future in done_futures:
            del self.future_to_msg[future]

    def start(self):
        Thread(target=self.consume).start()
