"""One-time idempotent AWS infrastructure setup for the wildchatbots EMR pipeline.

Creates and tags (Project=wildchatbots-emr) the long-lived resources used by
every cluster run:

- One shared S3 bucket (default name ``wildchatbots-emr-artifacts-<account-id>``,
  override with ``--bucket-name``) with a lifecycle rule that deletes objects
  under ``runs/`` after seven days (each run uses a folder there).
- A VPC (10.0.0.0/16).
- One /24 public subnet per **available** Availability Zone in the region (all
  zones returned by EC2), with auto-assign public IP.
- An Internet Gateway attached to the VPC.
- A route table with 0.0.0.0/0 -> IGW, associated with all public subnets.
- An S3 gateway VPC endpoint attached to the route table (free; keeps S3
  traffic on the AWS backbone for both EMRFS and boto3 reads of CommonCrawl).
- Two empty security groups (master, slave) that EMR populates at cluster
  launch and reuses across runs.
- Two IAM roles plus an instance profile, using the legacy EMR managed
  policies (AmazonElasticMapReduceforEC2Role and AmazonElasticMapReduceRole)
  to avoid the v2 policies' tagging requirements.

Writes the resulting IDs to infra.json (next to this file), which main.py
reads at run time. Re-running this script is safe: existing resources are
looked up by tag/name and reused.

Use ``--bucket-name`` to choose the shared artifacts bucket (globally unique
name); default is ``wildchatbots-emr-artifacts-<account-id>``.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("setup_infra")

PROJECT_TAG = "wildchatbots-emr"
INFRA_PATH = Path(__file__).with_name("infra.json")

# Pinned to the region where the public commoncrawl bucket lives. 
REGION = "us-east-1"

# Shared bucket for every EMR run; each run writes under RUNS_PREFIX/<run-id>/... .
# Lifecycle expires objects under RUNS_PREFIX after OBJECT_RETENTION_DAYS (per-object).
RUNS_PREFIX = "runs/"
OBJECT_RETENTION_DAYS = 7

VPC_CIDR = "10.0.0.0/16"


def _public_subnet_cidrs(count: int) -> list[str]:
    """Assign sequential /24s inside VPC_CIDR (10.0.1.0/24 .. 10.0.count.0/24)."""
    if count < 1:
        raise ValueError("need at least one availability zone")
    if count > 254:
        raise ValueError(
            f"{count} AZs exceed /24 slots derivable from {VPC_CIDR} (max 254)."
        )
    return [f"10.0.{i}.0/24" for i in range(1, count + 1)]

EC2_ROLE_NAME = "wildchatbots-emr-ec2-role"
SERVICE_ROLE_NAME = "wildchatbots-emr-service-role"
INSTANCE_PROFILE_NAME = EC2_ROLE_NAME

EC2_TRUST_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "ec2.amazonaws.com"},
            "Action": "sts:AssumeRole",
        }
    ],
}

EMR_TRUST_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {"Service": "elasticmapreduce.amazonaws.com"},
            "Action": "sts:AssumeRole",
        }
    ],
}

EC2_POLICY_ARN = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceforEC2Role"
SERVICE_POLICY_ARN = "arn:aws:iam::aws:policy/service-role/AmazonElasticMapReduceRole"

_BUCKET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")


def validate_bucket_name(name: str) -> None:
    """Enforce DNS-style S3 bucket naming before API calls."""
    if len(name) < 3 or len(name) > 63:
        raise ValueError(f"S3 bucket name must be 3-63 characters (got {len(name)})")
    if ".." in name:
        raise ValueError("S3 bucket name must not contain adjacent dots (..).")
    if not _BUCKET_NAME_RE.match(name):
        raise ValueError(
            f"Invalid S3 bucket name {name!r}: use lowercase letters, digits, dots, "
            "and hyphens; must start and end with a letter or digit."
        )


def _tag_specs(resource_type: str, name: str) -> list[dict]:
    return [
        {
            "ResourceType": resource_type,
            "Tags": [
                {"Key": "Project", "Value": PROJECT_TAG},
                {"Key": "Name", "Value": name},
            ],
        }
    ]


def _one(items: list, kind: str) -> dict | None:
    if not items:
        return None
    if len(items) > 1:
        log.warning(
            "Found %d %s tagged %s; using the first.", len(items), kind, PROJECT_TAG
        )
    return items[0]


def ensure_vpc(ec2) -> str:
    log.info("Ensuring VPC...")
    existing = ec2.describe_vpcs(
        Filters=[{"Name": "tag:Project", "Values": [PROJECT_TAG]}]
    )["Vpcs"]
    vpc = _one(existing, "VPC")
    if vpc:
        log.info("Reusing VPC %s", vpc["VpcId"])
        return vpc["VpcId"]

    resp = ec2.create_vpc(
        CidrBlock=VPC_CIDR,
        TagSpecifications=_tag_specs("vpc", f"{PROJECT_TAG}-vpc"),
    )
    vpc_id = resp["Vpc"]["VpcId"]
    ec2.get_waiter("vpc_available").wait(VpcIds=[vpc_id])
    ec2.modify_vpc_attribute(VpcId=vpc_id, EnableDnsSupport={"Value": True})
    ec2.modify_vpc_attribute(VpcId=vpc_id, EnableDnsHostnames={"Value": True})
    log.info("Created VPC %s", vpc_id)
    return vpc_id


def ensure_subnets(ec2, vpc_id: str) -> list[str]:
    log.info("Ensuring subnets...")
    az_resp = ec2.describe_availability_zones(
        Filters=[{"Name": "state", "Values": ["available"]}]
    )["AvailabilityZones"]
    azs = sorted(z["ZoneName"] for z in az_resp)
    cidrs = _public_subnet_cidrs(len(azs))
    log.info(
        "Building subnets for %d AZs (%s)",
        len(azs),
        ", ".join(azs),
    )

    existing = ec2.describe_subnets(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
        ]
    )["Subnets"]
    by_az = {s["AvailabilityZone"]: s for s in existing}

    subnet_ids: list[str] = []
    for cidr, az in zip(cidrs, azs):
        if az in by_az:
            subnet = by_az[az]
            log.info("Reusing subnet %s in %s", subnet["SubnetId"], az)
        else:
            resp = ec2.create_subnet(
                VpcId=vpc_id,
                CidrBlock=cidr,
                AvailabilityZone=az,
                TagSpecifications=_tag_specs(
                    "subnet", f"{PROJECT_TAG}-subnet-{az}"
                ),
            )
            subnet = resp["Subnet"]
            log.info("Created subnet %s in %s", subnet["SubnetId"], az)
        ec2.modify_subnet_attribute(
            SubnetId=subnet["SubnetId"], MapPublicIpOnLaunch={"Value": True}
        )
        subnet_ids.append(subnet["SubnetId"])
    return subnet_ids


def ensure_internet_gateway(ec2, vpc_id: str) -> str:
    log.info("Ensuring internet gateway...")
    attached = ec2.describe_internet_gateways(
        Filters=[
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
            {"Name": "attachment.vpc-id", "Values": [vpc_id]},
        ]
    )["InternetGateways"]
    igw = _one(attached, "internet gateway")
    if igw:
        log.info("Reusing IGW %s (attached)", igw["InternetGatewayId"])
        return igw["InternetGatewayId"]

    unattached = ec2.describe_internet_gateways(
        Filters=[{"Name": "tag:Project", "Values": [PROJECT_TAG]}]
    )["InternetGateways"]
    igw = _one(unattached, "internet gateway")
    if igw is None:
        resp = ec2.create_internet_gateway(
            TagSpecifications=_tag_specs("internet-gateway", f"{PROJECT_TAG}-igw")
        )
        igw = resp["InternetGateway"]
        log.info("Created IGW %s", igw["InternetGatewayId"])

    ec2.attach_internet_gateway(
        InternetGatewayId=igw["InternetGatewayId"], VpcId=vpc_id
    )
    log.info("Attached IGW %s to VPC %s", igw["InternetGatewayId"], vpc_id)
    return igw["InternetGatewayId"]


def ensure_route_table(ec2, vpc_id: str, igw_id: str, subnet_ids: list[str]) -> str:
    log.info("Ensuring route table...")
    existing = ec2.describe_route_tables(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
        ]
    )["RouteTables"]
    rt = _one(existing, "route table")
    if rt is None:
        resp = ec2.create_route_table(
            VpcId=vpc_id,
            TagSpecifications=_tag_specs("route-table", f"{PROJECT_TAG}-public-rt"),
        )
        rt = resp["RouteTable"]
        log.info("Created route table %s", rt["RouteTableId"])

    rt_id = rt["RouteTableId"]

    routes = {r.get("DestinationCidrBlock"): r for r in rt.get("Routes", [])}
    if "0.0.0.0/0" not in routes:
        ec2.create_route(
            RouteTableId=rt_id,
            DestinationCidrBlock="0.0.0.0/0",
            GatewayId=igw_id,
        )
        log.info("Added 0.0.0.0/0 -> %s on route table %s", igw_id, rt_id)

    associated = {a.get("SubnetId") for a in rt.get("Associations", [])}
    for subnet_id in subnet_ids:
        if subnet_id not in associated:
            ec2.associate_route_table(RouteTableId=rt_id, SubnetId=subnet_id)
            log.info("Associated subnet %s with route table %s", subnet_id, rt_id)
    return rt_id


def ensure_s3_endpoint(ec2, vpc_id: str, route_table_id: str, region: str) -> str:
    log.info("Ensuring S3 gateway endpoint...")
    service_name = f"com.amazonaws.{region}.s3"
    existing = ec2.describe_vpc_endpoints(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "service-name", "Values": [service_name]},
        ]
    )["VpcEndpoints"]
    endpoint = _one(existing, "S3 endpoint")
    if endpoint:
        log.info("Reusing S3 endpoint %s", endpoint["VpcEndpointId"])
        if route_table_id not in endpoint.get("RouteTableIds", []):
            ec2.modify_vpc_endpoint(
                VpcEndpointId=endpoint["VpcEndpointId"],
                AddRouteTableIds=[route_table_id],
            )
            log.info(
                "Attached route table %s to endpoint %s",
                route_table_id,
                endpoint["VpcEndpointId"],
            )
        return endpoint["VpcEndpointId"]

    resp = ec2.create_vpc_endpoint(
        VpcId=vpc_id,
        ServiceName=service_name,
        VpcEndpointType="Gateway",
        RouteTableIds=[route_table_id],
        TagSpecifications=_tag_specs("vpc-endpoint", f"{PROJECT_TAG}-s3-endpoint"),
    )
    endpoint_id = resp["VpcEndpoint"]["VpcEndpointId"]
    log.info("Created S3 endpoint %s", endpoint_id)
    return endpoint_id


def ensure_security_groups(ec2, vpc_id: str) -> dict[str, str]:
    log.info("Ensuring security groups...")
    out: dict[str, str] = {}
    for role in ("master", "slave"):
        name = f"{PROJECT_TAG}-{role}"
        existing = ec2.describe_security_groups(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "group-name", "Values": [name]},
            ]
        )["SecurityGroups"]
        sg = _one(existing, f"{role} SG")
        if sg:
            log.info("Reusing %s SG %s", role, sg["GroupId"])
            out[role] = sg["GroupId"]
            continue

        resp = ec2.create_security_group(
            VpcId=vpc_id,
            GroupName=name,
            Description=f"EMR {role} group; rules populated by EMR at cluster launch.",
            TagSpecifications=_tag_specs("security-group", name),
        )
        out[role] = resp["GroupId"]
        log.info("Created %s SG %s", role, resp["GroupId"])
    return out


def ensure_data_bucket(session, bucket_name: str | None = None) -> str:
    """Create or reuse one regional bucket; apply lifecycle on RUNS_PREFIX only."""
    s3 = session.client("s3")
    sts = session.client("sts")
    if bucket_name is None:
        account_id = sts.get_caller_identity()["Account"]
        bucket_name = f"{PROJECT_TAG}-artifacts-{account_id}".lower()
    else:
        bucket_name = bucket_name.strip().lower()
        if not bucket_name:
            raise ValueError("--bucket-name must not be empty")
        validate_bucket_name(bucket_name)

    try:
        s3.head_bucket(Bucket=bucket_name)
        log.info("Reusing data bucket %s", bucket_name)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code not in ("404", "NoSuchBucket"):
            if code == "403":
                raise RuntimeError(
                    f"S3 bucket {bucket_name!r} exists but is not accessible to this account."
                ) from e
            raise
        log.info("Creating data bucket %s...", bucket_name)
        if REGION == "us-east-1":
            s3.create_bucket(Bucket=bucket_name)
        else:
            s3.create_bucket(
                Bucket=bucket_name,
                CreateBucketConfiguration={"LocationConstraint": REGION},
            )
        log.info("Created data bucket %s", bucket_name)

    s3.put_bucket_tagging(
        Bucket=bucket_name,
        Tagging={
            "TagSet": [
                {"Key": "Project", "Value": PROJECT_TAG},
                {"Key": "Name", "Value": f"{PROJECT_TAG}-artifacts"},
            ]
        },
    )

    s3.put_bucket_lifecycle_configuration(
        Bucket=bucket_name,
        LifecycleConfiguration={
            "Rules": [
                {
                    "ID": "expire-run-objects",
                    "Status": "Enabled",
                    "Filter": {"Prefix": RUNS_PREFIX},
                    "Expiration": {"Days": OBJECT_RETENTION_DAYS},
                },
                {
                    "ID": "abort-run-mpu",
                    "Status": "Enabled",
                    "Filter": {"Prefix": RUNS_PREFIX},
                    "AbortIncompleteMultipartUpload": {
                        "DaysAfterInitiation": OBJECT_RETENTION_DAYS,
                    },
                },
            ],
        },
    )
    log.info(
        "Applied %s-day lifecycle on s3://%s/%s*",
        OBJECT_RETENTION_DAYS,
        bucket_name,
        RUNS_PREFIX,
    )

    return bucket_name


def ensure_iam_roles(iam) -> tuple[str, str]:
    log.info("Ensuring IAM roles...")

    def _ensure_role(role_name: str, trust_policy: dict, policy_arn: str) -> None:
        try:
            iam.create_role(
                RoleName=role_name,
                AssumeRolePolicyDocument=json.dumps(trust_policy),
                Tags=[{"Key": "Project", "Value": PROJECT_TAG}],
            )
            iam.get_waiter("role_exists").wait(RoleName=role_name)
            log.info("Created role %s", role_name)
        except iam.exceptions.EntityAlreadyExistsException:
            log.info("Reusing role %s", role_name)
        iam.attach_role_policy(RoleName=role_name, PolicyArn=policy_arn)

    _ensure_role(EC2_ROLE_NAME, EC2_TRUST_POLICY, EC2_POLICY_ARN)
    _ensure_role(SERVICE_ROLE_NAME, EMR_TRUST_POLICY, SERVICE_POLICY_ARN)

    try:
        iam.create_instance_profile(InstanceProfileName=INSTANCE_PROFILE_NAME)
        iam.get_waiter("instance_profile_exists").wait(
            InstanceProfileName=INSTANCE_PROFILE_NAME
        )
        log.info("Created instance profile %s", INSTANCE_PROFILE_NAME)
    except iam.exceptions.EntityAlreadyExistsException:
        log.info("Reusing instance profile %s", INSTANCE_PROFILE_NAME)

    profile = iam.get_instance_profile(
        InstanceProfileName=INSTANCE_PROFILE_NAME
    )["InstanceProfile"]
    if not any(r["RoleName"] == EC2_ROLE_NAME for r in profile["Roles"]):
        iam.add_role_to_instance_profile(
            InstanceProfileName=INSTANCE_PROFILE_NAME, RoleName=EC2_ROLE_NAME
        )
        log.info(
            "Added role %s to instance profile %s",
            EC2_ROLE_NAME,
            INSTANCE_PROFILE_NAME,
        )

    return EC2_ROLE_NAME, SERVICE_ROLE_NAME


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bucket-name",
        metavar="NAME",
        help=(
            "Globally unique DNS-style name for the shared EMR artifacts bucket. "
            "Default: wildchatbots-emr-artifacts-<aws-account-id>."
        ),
    )
    args = parser.parse_args()

    log.info("Region: %s (hardcoded)", REGION)

    session = boto3.session.Session(region_name=REGION)
    data_bucket = ensure_data_bucket(session, bucket_name=args.bucket_name)
    ec2 = session.client("ec2")
    iam = session.client("iam")

    vpc_id = ensure_vpc(ec2)
    subnet_ids = ensure_subnets(ec2, vpc_id)
    igw_id = ensure_internet_gateway(ec2, vpc_id)
    rt_id = ensure_route_table(ec2, vpc_id, igw_id, subnet_ids)
    endpoint_id = ensure_s3_endpoint(ec2, vpc_id, rt_id, REGION)
    sgs = ensure_security_groups(ec2, vpc_id)
    ec2_role, service_role = ensure_iam_roles(iam)

    # Brief sleep helps fresh roles propagate before the first cluster launch.
    time.sleep(5)

    infra = {
        "region": REGION,
        "data_bucket": data_bucket,
        "runs_prefix": RUNS_PREFIX,
        "vpc_id": vpc_id,
        "subnet_ids": subnet_ids,
        "internet_gateway_id": igw_id,
        "route_table_id": rt_id,
        "s3_endpoint_id": endpoint_id,
        "master_sg_id": sgs["master"],
        "slave_sg_id": sgs["slave"],
        "service_access_sg_id": None,
        "ec2_role_name": ec2_role,
        "service_role_name": service_role,
        "instance_profile_name": INSTANCE_PROFILE_NAME,
    }

    INFRA_PATH.write_text(json.dumps(infra, indent=2) + "\n")
    log.info("Wrote %s", INFRA_PATH)
    print(json.dumps(infra, indent=2))


if __name__ == "__main__":
    main()
