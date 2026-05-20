#!/bin/bash
# Bootstrap action for the wildchatbots EMR cluster.
#
# EMR 7.13.0 ships Python 3.11 as the default for Apache Spark on Amazon
# Linux 2023, so /usr/bin/python3.11 is already present and PYSPARK_PYTHON
# already points at it. We pin to `python3.11 -m pip` explicitly (instead
# of `python3 -m pip`) so this script keeps installing into the right
# interpreter even if a future EMR release shifts /usr/bin/python3.
#
# `set -euo pipefail` plus `pip --retries` makes a transient PyPI hiccup
# fail the bootstrap loudly instead of silently leaving an executor without
# the required packages.

set -euo pipefail

sudo python3.11 -m pip install --retries 5 \
    'boto3' \
    'warcio==1.8.1' 
