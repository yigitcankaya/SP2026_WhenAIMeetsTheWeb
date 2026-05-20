"""Submit one EMR cluster + Spark step for the wildchatbots pipeline.

Long-lived AWS resources (VPC, subnets, shared S3 bucket with lifecycle on
``runs/``, IAM roles, …) are provisioned once by setup_infra.py and reused via
infra.json. Each run uploads scripts and inputs under ``runs/<run-id>/`` in the
shared bucket; lifecycle deletes those objects after the retention period set in
setup_infra.py.

This script submits the cluster and exits. Watch progress in the EMR console;
the cluster auto-terminates after the step finishes (success or failure).
"""

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("main")

CODE_DIR = Path(__file__).resolve().parent
INFRA_PATH = CODE_DIR / "infra.json"
CONFIG_PATH = CODE_DIR / "ec2-config.json"

REGION = "us-east-1"

# Default vCPU per instance type when ec2-config omits WeightedCapacity (EMR uses the same).
_INSTANCE_VCPU = {
    "c7g.4xlarge": 16,
    "m5.2xlarge": 8,
}
_PARTITIONS_PER_CORE = 20 

PROJECT_TAG = "wildchatbots-emr"

# Spark driver script uploaded to S3 and passed to spark-submit (e.g. sparkjob_fastwarc.py).
SPARK_DRIVER_SCRIPT = "sparkjob.py"


def load_infra():
    if not INFRA_PATH.exists():
        sys.exit(
            f"{INFRA_PATH} not found. Run `python setup_infra.py` first to provision "
            "the long-lived AWS resources for this project."
        )
    return json.loads(INFRA_PATH.read_text())


def count_warc_list_lines(warc_path: Path) -> int:
    """Non-empty lines in the WARC URI list (one path per Spark task at most)."""
    n = 0
    with warc_path.open("r", encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.strip():
                n += 1
    return n


def _fleet_target_vcpus(fleet: dict) -> int:
    """Upper-bound YARN vCPU for this instance fleet from Target*Capacity + weights.

    EMR instance-fleet targets are in capacity *units*. When WeightedCapacity is set
    (or defaults) to the instance vCPU, *units* equals total vCPU for that fleet.
    If TargetOnDemandCapacity is a small integer with no explicit WeightedCapacity,
    EMR still launches whole instances — treat capacity as *instance count* × vCPU.
    """
    od = fleet.get("TargetOnDemandCapacity") or 0
    sp = fleet.get("TargetSpotCapacity") or 0
    total_units = od + sp
    if total_units <= 0:
        return 0
    caps = fleet.get("InstanceTypeConfigs") or []
    if not caps:
        return 0
    first = caps[0]
    itype = first["InstanceType"]
    vcpu = _INSTANCE_VCPU.get(itype, 16)
    weight = first.get("WeightedCapacity")
    if weight is None:
        weight = vcpu
    # Single-type fleets: units == vCPU when each weighted unit is one vCPU (task fleet pattern).
    if weight == vcpu:
        if total_units >= vcpu:
            return total_units
        # e.g. CORE TargetOnDemandCapacity 1 for one c7g.4xlarge, no WeightedCapacity key
        if first.get("WeightedCapacity") is None:
            return total_units * vcpu
        return total_units
    launched = max(1, (total_units + weight - 1) // weight)
    return launched * vcpu


def task_fleet_target_vcpus(ec2: dict) -> int:
    """Target executor vCPU from the TASK instance fleet only (CORE excluded).

    EMR ``TargetSpotCapacity`` / ``TargetOnDemandCapacity`` are capacity units; when
    ``WeightedCapacity`` matches vCPU per instance, that sum equals total task-fleet
    vCPU (e.g. 288). That matches typical *concurrent* map slots from TASK nodes;
    CORE often contributes much less to executors in practice for this layout.
    """
    for fleet in ec2.get("InstanceFleets", []):
        if fleet.get("InstanceFleetType") == "TASK":
            return _fleet_target_vcpus(fleet)
    return 0


def compute_num_input_partitions(warc_path: Path, ec2: dict) -> int:
    """min(non_empty_lines, PARTITIONS_PER_CORE × TASK fleet vCPU), at least 1."""
    lines = count_warc_list_lines(warc_path)
    if lines == 0:
        sys.exit(f"warc list has no non-empty lines: {warc_path}")
    cores = task_fleet_target_vcpus(ec2)
    if cores <= 0:
        sys.exit(
            "ec2-config has no TASK InstanceFleet or zero capacity; cannot size partitions."
        )
    target_tasks = _PARTITIONS_PER_CORE * cores
    return max(1, min(lines, target_tasks))


def upload_run_artifacts(s3_resource, bucket: str, run_prefix: str, warc_path: Path) -> None:
    """Upload scripts and inputs under run_prefix (must end with `/`)."""
    bucket_obj = s3_resource.Bucket(bucket)
    uploads = [
        (CODE_DIR / SPARK_DRIVER_SCRIPT, f"{run_prefix}scripts/{SPARK_DRIVER_SCRIPT}"),
        (CODE_DIR / "bootstrap-action.sh", f"{run_prefix}scripts/bootstrap-action.sh"),
        (warc_path, f"{run_prefix}input/{warc_path.name}"),
        (CODE_DIR / "plugins.csv", f"{run_prefix}input/plugins.csv"),
    ]
    for local_path, key in uploads:
        if not local_path.is_file():
            sys.exit(f"required file missing for upload: {local_path}")
        bucket_obj.upload_file(str(local_path), key)
        logger.info("Uploaded s3://%s/%s", bucket, key)


def parse_cli_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--warc-file",
        required=True,
        help="Path to a list of WARC URIs (one URI per line). Relative paths "
             "are resolved against the directory containing main.py. "
             "Example: --warc-file ../warcs/2025-33.txt",
    )
    return parser.parse_args()


def main():
    cli = parse_cli_args()

    warc_path = Path(cli.warc_file)
    if not warc_path.is_absolute():
        warc_path = (CODE_DIR / warc_path).resolve()
    if not warc_path.is_file():
        sys.exit(f"warc file not found: {warc_path}")

    snapshot_id = warc_path.stem
    PREFIX = f"emr-wildchatbots-{snapshot_id}"
    tags = {"Project": PROJECT_TAG, "Snapshot": snapshot_id}

    infra = load_infra()
    if infra.get("region") and infra["region"] != REGION:
        sys.exit(
            f"infra.json region ({infra['region']}) does not match {REGION}. "
            "Re-run setup_infra.py."
        )

    bucket_name = infra.get("data_bucket")
    if not bucket_name:
        sys.exit(
            "infra.json has no data_bucket. Re-run setup_infra.py to create the "
            "shared artifacts bucket."
        )

    runs_prefix = infra.get("runs_prefix", "runs/")
    if not runs_prefix.endswith("/"):
        runs_prefix = runs_prefix + "/"

    session = boto3.session.Session(region_name=REGION)
    s3_resource = session.resource("s3")
    emr_client = session.client("emr")

    run_folder = f"{PREFIX}-{time.time_ns()}"
    run_prefix = f"{runs_prefix}{run_folder}/"

    upload_run_artifacts(s3_resource, bucket_name, run_prefix, warc_path)

    script_key = f"{run_prefix}scripts/{SPARK_DRIVER_SCRIPT}"
    bootstrap_key = f"{run_prefix}scripts/bootstrap-action.sh"
    warc_key = f"{run_prefix}input/{warc_path.name}"
    plugins_key = f"{run_prefix}input/plugins.csv"

    config = json.loads(CONFIG_PATH.read_text())
    num_input_partitions = compute_num_input_partitions(warc_path, config)
    task_vcpus = task_fleet_target_vcpus(config)
    logger.info(
        "Partitions: %s (non-empty WARC lines capped by %s × TASK fleet vCPU %s; "
        "typically ~%s map tasks run at once, the rest queue)",
        num_input_partitions,
        _PARTITIONS_PER_CORE,
        task_vcpus,
        task_vcpus,
    )

    cc_step = {
        "Name": "wildchatbots_count",
        "ActionOnFailure": "TERMINATE_CLUSTER",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--master", "yarn",
                "--deploy-mode", "client",
                f"s3://{bucket_name}/{script_key}",
                "--input", f"s3a://{bucket_name}/{warc_key}",
                "--output", f"s3a://{bucket_name}/{run_prefix}output",
                "--log_level", "DEBUG",
                "--chatbot_plugins", f"s3://{bucket_name}/{plugins_key}",
                "--num_input_partitions",
                str(num_input_partitions),
            ],
        },
    }

    instances = {
        "InstanceFleets": config["InstanceFleets"],
        "Ec2SubnetIds": infra["subnet_ids"],
        "EmrManagedMasterSecurityGroup": infra["master_sg_id"],
        "EmrManagedSlaveSecurityGroup": infra["slave_sg_id"],
        "KeepJobFlowAliveWhenNoSteps": False,
    }
    if infra.get("service_access_sg_id"):
        instances["ServiceAccessSecurityGroup"] = infra["service_access_sg_id"]

    cluster_name = f"{run_folder}-cluster"
    log_uri = f"s3://{bucket_name}/{run_prefix}logs"

    for attempt in range(5):
        try:
            response = emr_client.run_job_flow(
                Name=cluster_name,
                ReleaseLabel="emr-7.13.0",
                LogUri=log_uri,
                Instances=instances,
                BootstrapActions=[
                    {
                        "Name": "libraries",
                        "ScriptBootstrapAction": {
                            "Args": [],
                            "Path": f"s3://{bucket_name}/{bootstrap_key}",
                        },
                    }
                ],
                Steps=[cc_step],
                Applications=[
                    {"Name": "Hadoop"},
                    {"Name": "Spark"},
                ],
                JobFlowRole=infra["instance_profile_name"],
                ServiceRole=infra["service_role_name"],
                Configurations=config["Configurations"],
                Tags=[{"Key": k, "Value": v} for k, v in tags.items()],
            )
            cluster_id = response["JobFlowId"]
            console_url = (
                f"https://{REGION}.console.aws.amazon.com/emr/home"
                f"?region={REGION}#/clusterDetails/{cluster_id}"
            )
            logger.info("Submitted cluster %s", cluster_id)
            logger.info("Watch progress: %s", console_url)
            logger.info(
                "Run prefix s3://%s/%s (output under …/output)",
                bucket_name,
                run_prefix.rstrip("/"),
            )
            return
        except ClientError:
            logger.warning("run_job_flow failed; retrying in 10s...")
            time.sleep(10)
            if attempt == 4:
                raise


if __name__ == "__main__":
    main()
