import argparse
import csv
import io
import logging
import os
from concurrent.futures import ThreadPoolExecutor

import boto3
import botocore.client
from botocore.config import Config as BotoConfig

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

from warcio.archiveiterator import ArchiveIterator
from warcio.recordloader import ArchiveLoadFailed, ArcWarcRecord

LOGGING_FORMAT = '%(asctime)s %(levelname)s %(name)s: %(message)s'
COMMONCRAWL_BUCKET = 'commoncrawl'
HTML_TYPES = ('text/html', 'application/xhtml+xml')

# Tuned for the Common Crawl read pattern: many sequential streamed gets,
# occasional 5xx/throttling. Adaptive retry mode backs off based on observed
# throttling. Module-level so the client is cached per Python worker process
# (PySpark workers persist across tasks via spark.python.worker.reuse).
_BOTO_CONFIG = BotoConfig(
    retries={'max_attempts': 8, 'mode': 'adaptive'},
    connect_timeout=10,
    read_timeout=120,
    user_agent_extra='wildchatbots/1.0',
)
_S3_CLIENT = None
# Set in _ensure_executor_logging so executors emit log.info to container stderr.
_executor_logging_pid = None


def _get_s3_client():
    global _S3_CLIENT
    if _S3_CLIENT is None:
        _S3_CLIENT = boto3.client('s3', config=_BOTO_CONFIG)
    return _S3_CLIENT


def _clear_cached_s3_client():
    """Avoid cloudpickle serializing the driver's boto3 client (SSLContext)."""
    global _S3_CLIENT
    if _S3_CLIENT is not None:
        _S3_CLIENT.close()
        _S3_CLIENT = None


class ChatbotJob:
    """Scan Common Crawl WARCs for chatbot-plugin URL signatures."""

    name = 'ChatbotJob'

    output_schema = StructType([
        StructField('url', StringType(), True),
        StructField('chatbot', StringType(), True),
    ])

    num_output_partitions = 8

    def run(self):
        self.args = self.parse_arguments()
        self.num_input_partitions = self.args.num_input_partitions
        self.load_plugin_targets()

        session = SparkSession.builder.appName(self.name).getOrCreate()
        self.init_logging(self.args.log_level, session)
        self.init_accumulators(session)
        self.run_job(session)
        session.stop()

    def parse_arguments(self):
        parser = argparse.ArgumentParser(prog=self.name, description=self.__doc__)
        parser.add_argument('--input', required=True,
                            help='Path to file listing input WARC paths')
        parser.add_argument('--output', required=True,
                            help='Output path (CSV, written via Spark)')
        parser.add_argument('--chatbot_plugins', required=True,
                            help='s3://bucket/key.csv with plugin search strings')
        parser.add_argument('--log_level', default='WARN')
        parser.add_argument(
            '--num_input_partitions',
            type=int,
            default=600,
            help='minPartitions for the WARC list textFile (main.py sets from cluster size)',
        )
        return parser.parse_args()

    def init_logging(self, level, session):
        if isinstance(level, str):
            level = getattr(logging, level.upper(), logging.WARNING)
        logging.basicConfig(level=level, format=LOGGING_FORMAT, force=True)
        logging.getLogger(self.name).setLevel(level)
        session.sparkContext.setLogLevel(logging.getLevelName(level))

    def init_accumulators(self, session):
        sc = session.sparkContext
        self.records_processed = sc.accumulator(0)
        self.warc_input_processed = sc.accumulator(0)
        self.warc_input_failed = sc.accumulator(0)

    def log_accumulators(self):
        log = logging.getLogger(self.name)
        log.info('WARC input files processed = %s', self.warc_input_processed.value)
        log.info('WARC input files failed    = %s', self.warc_input_failed.value)
        log.info('WARC records processed     = %s', self.records_processed.value)

    def load_plugin_targets(self):
        bucket, key = self.args.chatbot_plugins.replace('s3://', '').split('/', 1)
        body = _get_s3_client().get_object(
            Bucket=bucket, Key=key)['Body'].read().decode('utf-8')
        plugins = list(csv.DictReader(io.StringIO(body)))
        self.target_plugins = [row['plugin_name'] for row in plugins]
        self.target_bytes = [
            [s.encode('utf-8') for s in row['search_string'].split(' OR ')]
            for row in plugins
        ]
        _clear_cached_s3_client()

    def run_job(self, session):
        log = logging.getLogger(self.name)
        input_data = session.sparkContext.textFile(
            self.args.input, minPartitions=self.num_input_partitions)
        log.info('Number of partitions: %d', input_data.getNumPartitions())

        output = input_data.mapPartitions(self.process_warcs)

        # repartition (not coalesce) inserts a shuffle barrier so the upstream
        # mapPartitions stage runs at full parallelism even when writing to a
        # single output file.
        session.createDataFrame(output, schema=self.output_schema) \
            .repartition(self.num_output_partitions) \
            .write.mode('overwrite').option('header', 'true').csv(self.args.output)
        self.log_accumulators()

    def _ensure_executor_logging(self):
        """Wire Python logging on executors (mapPartitions never calls init_logging)."""
        global _executor_logging_pid
        pid = os.getpid()
        if _executor_logging_pid == pid:
            return
        name = str(self.args.log_level).upper()
        level = getattr(logging, name, logging.WARNING)
        logging.basicConfig(level=level, format=LOGGING_FORMAT, force=True)
        logging.getLogger(self.name).setLevel(level)
        _executor_logging_pid = pid

    def process_warcs(self, iterator):
        self._ensure_executor_logging()
        uris = list(iterator)
        if not uris:
            return
        # Single look-ahead: initiate GetObject for WARC i+1 while parsing i.
        # (warcio streams sequentially; only one extra open body is useful.)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.fetch_warc, uris[0])
            for i, uri in enumerate(uris):
                stream = future.result()
                future = (
                    pool.submit(self.fetch_warc, uris[i + 1])
                    if i + 1 < len(uris) else None)
                self.warc_input_processed.add(1)
                if stream is None:
                    continue
                try:
                    yield from self.process_warc(uri, stream)
                finally:
                    stream.close()

    def fetch_warc(self, uri):
        log = logging.getLogger(self.name)
        log.info('Reading from S3 %s', uri)
        try:
            return _get_s3_client().get_object(
                Bucket=COMMONCRAWL_BUCKET, Key=uri)['Body']
        except botocore.client.ClientError as e:
            log.error('Failed to download %s: %s', uri, e)
            self.warc_input_failed.add(1)
            return None

    def process_warc(self, uri, stream):
        try:
            for record in ArchiveIterator(stream, arc2warc=True):
                yield from self.process_record(record)
                self.records_processed.add(1)
        except ArchiveLoadFailed as e:
            self.warc_input_failed.add(1)
            logging.getLogger(self.name).error('Invalid WARC: %s - %s', uri, e)

    def process_record(self, record):
        if record.rec_type != 'response' or not self.is_html(record):
            return
        content = record.content_stream().read()
        url = record.rec_headers.get_header('WARC-Target-URI')
        for plugin, needles in zip(self.target_plugins, self.target_bytes):
            if any(n in content for n in needles):
                yield url, plugin

    @staticmethod
    def is_html(record: ArcWarcRecord):
        identified = record.rec_headers.get_header('WARC-Identified-Payload-Type')
        if identified in HTML_TYPES:
            return True
        ct = record.http_headers.get_header('content-type')
        return bool(ct and any(h in ct for h in HTML_TYPES))


if __name__ == '__main__':
    ChatbotJob().run()
