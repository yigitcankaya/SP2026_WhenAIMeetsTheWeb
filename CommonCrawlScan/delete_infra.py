"""Teardown counterpart to setup_infra.py.

Deletes the long-lived AWS resources tagged Project=wildchatbots-emr in
reverse dependency order:

    S3 gateway endpoint
    custom route table (after disassociating subnets)
    subnets
    internet gateway (after detaching from VPC)
    security groups (after revoking ingress + egress rules)
    VPC
    shared S3 artifacts bucket (after emptying all objects / MPU)
    instance profile + IAM roles
    infra.json

Resources are matched by tag/name, so anything created outside this project
is left alone. Re-runs are safe; missing resources are skipped.

Pass --yes / -y to skip the confirmation prompt. If a cluster is still
attached to the security groups (e.g. it was terminated seconds ago),
delete_security_group is retried for up to 10 minutes on DependencyViolation
while EMR releases the ENIs.

Terminate any active EMR clusters that still use this project's bucket before
running teardown, or log writes may fail briefly during deletion.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("delete_infra")

# Must match the constants in setup_infra.py.
PROJECT_TAG = "wildchatbots-emr"
INFRA_PATH = Path(__file__).with_name("infra.json")
REGION = "us-east-1"

EC2_ROLE_NAME = "wildchatbots-emr-ec2-role"
SERVICE_ROLE_NAME = "wildchatbots-emr-service-role"
INSTANCE_PROFILE_NAME = EC2_ROLE_NAME


def find_vpc_ids(ec2) -> list[str]:
    return [
        v["VpcId"]
        for v in ec2.describe_vpcs(
            Filters=[{"Name": "tag:Project", "Values": [PROJECT_TAG]}]
        )["Vpcs"]
    ]


def delete_s3_endpoint(ec2, vpc_id: str) -> None:
    eps = ec2.describe_vpc_endpoints(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "service-name", "Values": [f"com.amazonaws.{REGION}.s3"]},
        ]
    )["VpcEndpoints"]
    if not eps:
        return
    ids = [e["VpcEndpointId"] for e in eps]
    try:
        ec2.delete_vpc_endpoints(VpcEndpointIds=ids)
        log.info("Deleted S3 endpoint(s): %s", ", ".join(ids))
    except ClientError as e:
        log.warning("Could not delete endpoint(s) %s: %s", ids, e)


def delete_route_table(ec2, vpc_id: str) -> None:
    rts = ec2.describe_route_tables(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
        ]
    )["RouteTables"]
    for rt in rts:
        for assoc in rt.get("Associations", []):
            if assoc.get("Main"):
                continue
            try:
                ec2.disassociate_route_table(
                    AssociationId=assoc["RouteTableAssociationId"]
                )
                log.info("Disassociated %s", assoc["RouteTableAssociationId"])
            except ClientError as e:
                log.warning(
                    "Could not disassociate %s: %s",
                    assoc["RouteTableAssociationId"],
                    e,
                )
        try:
            ec2.delete_route_table(RouteTableId=rt["RouteTableId"])
            log.info("Deleted route table %s", rt["RouteTableId"])
        except ClientError as e:
            log.warning("Could not delete route table %s: %s", rt["RouteTableId"], e)


def delete_subnets(ec2, vpc_id: str) -> None:
    subnets = ec2.describe_subnets(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
        ]
    )["Subnets"]
    for s in subnets:
        try:
            ec2.delete_subnet(SubnetId=s["SubnetId"])
            log.info("Deleted subnet %s", s["SubnetId"])
        except ClientError as e:
            log.warning("Could not delete subnet %s: %s", s["SubnetId"], e)


def delete_internet_gateways(ec2, vpc_id: str) -> None:
    igws = ec2.describe_internet_gateways(
        Filters=[
            {"Name": "tag:Project", "Values": [PROJECT_TAG]},
            {"Name": "attachment.vpc-id", "Values": [vpc_id]},
        ]
    )["InternetGateways"]
    for igw in igws:
        igw_id = igw["InternetGatewayId"]
        for att in igw.get("Attachments", []):
            try:
                ec2.detach_internet_gateway(
                    InternetGatewayId=igw_id, VpcId=att["VpcId"]
                )
                log.info("Detached IGW %s from %s", igw_id, att["VpcId"])
            except ClientError as e:
                log.warning("Could not detach IGW %s: %s", igw_id, e)
        try:
            ec2.delete_internet_gateway(InternetGatewayId=igw_id)
            log.info("Deleted IGW %s", igw_id)
        except ClientError as e:
            log.warning("Could not delete IGW %s: %s", igw_id, e)


def delete_security_groups(ec2, vpc_id: str) -> None:
    sgs = ec2.describe_security_groups(
        Filters=[
            {"Name": "vpc-id", "Values": [vpc_id]},
            {
                "Name": "group-name",
                "Values": [f"{PROJECT_TAG}-master", f"{PROJECT_TAG}-slave"],
            },
        ]
    )["SecurityGroups"]

    # Revoke rules first; EMR adds cross-references between master and slave
    # SGs that would otherwise block deletion.
    for sg in sgs:
        if sg.get("IpPermissions"):
            try:
                ec2.revoke_security_group_ingress(
                    GroupId=sg["GroupId"], IpPermissions=sg["IpPermissions"]
                )
                log.info("Revoked ingress on %s", sg["GroupId"])
            except ClientError as e:
                log.warning("Could not revoke ingress on %s: %s", sg["GroupId"], e)
        if sg.get("IpPermissionsEgress"):
            try:
                ec2.revoke_security_group_egress(
                    GroupId=sg["GroupId"], IpPermissions=sg["IpPermissionsEgress"]
                )
                log.info("Revoked egress on %s", sg["GroupId"])
            except ClientError as e:
                log.warning("Could not revoke egress on %s: %s", sg["GroupId"], e)

    # Retry on DependencyViolation: a recently terminated cluster's ENIs may
    # still be detaching when teardown runs.
    for sg in sgs:
        for attempt in range(20):
            try:
                ec2.delete_security_group(GroupId=sg["GroupId"])
                log.info("Deleted SG %s", sg["GroupId"])
                break
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code")
                if code == "DependencyViolation" and attempt < 19:
                    log.info(
                        "DependencyViolation on %s; waiting 30s for ENIs to release...",
                        sg["GroupId"],
                    )
                    time.sleep(30)
                else:
                    log.warning("Could not delete SG %s: %s", sg["GroupId"], e)
                    break


def empty_and_delete_bucket(s3, bucket_name: str | None) -> None:
    if not bucket_name:
        log.info("No data_bucket in infra.json; skipping S3 bucket deletion.")
        return

    log.info("Deleting shared data bucket %s...", bucket_name)
    try:
        s3.head_bucket(Bucket=bucket_name)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket"):
            log.info("Bucket %s does not exist; skipping.", bucket_name)
            return
        log.warning(
            "Could not verify bucket %s (error %s); attempting empty + delete anyway.",
            bucket_name,
            code,
        )

    paginator = s3.get_paginator("list_object_versions")
    for page in paginator.paginate(Bucket=bucket_name):
        to_delete = []
        for v in page.get("Versions", []):
            to_delete.append({"Key": v["Key"], "VersionId": v["VersionId"]})
        for m in page.get("DeleteMarkers", []):
            to_delete.append({"Key": m["Key"], "VersionId": m["VersionId"]})
        for i in range(0, len(to_delete), 1000):
            batch = to_delete[i : i + 1000]
            s3.delete_objects(Bucket=bucket_name, Delete={"Objects": batch, "Quiet": True})

    mpu_paginator = s3.get_paginator("list_multipart_uploads")
    for page in mpu_paginator.paginate(Bucket=bucket_name):
        for u in page.get("Uploads", []):
            s3.abort_multipart_upload(
                Bucket=bucket_name,
                Key=u["Key"],
                UploadId=u["UploadId"],
            )

    try:
        s3.delete_bucket(Bucket=bucket_name)
        log.info("Deleted bucket %s", bucket_name)
    except ClientError as e:
        log.warning("Could not delete bucket %s: %s", bucket_name, e)


def delete_vpc(ec2, vpc_id: str) -> None:
    try:
        ec2.delete_vpc(VpcId=vpc_id)
        log.info("Deleted VPC %s", vpc_id)
    except ClientError as e:
        log.warning("Could not delete VPC %s: %s", vpc_id, e)


def delete_iam(iam) -> None:
    log.info("Deleting IAM resources...")
    try:
        iam.remove_role_from_instance_profile(
            InstanceProfileName=INSTANCE_PROFILE_NAME, RoleName=EC2_ROLE_NAME
        )
        log.info("Removed role %s from instance profile", EC2_ROLE_NAME)
    except iam.exceptions.NoSuchEntityException:
        pass
    except ClientError as e:
        log.warning("Could not remove role from instance profile: %s", e)

    try:
        iam.delete_instance_profile(InstanceProfileName=INSTANCE_PROFILE_NAME)
        log.info("Deleted instance profile %s", INSTANCE_PROFILE_NAME)
    except iam.exceptions.NoSuchEntityException:
        pass
    except ClientError as e:
        log.warning("Could not delete instance profile: %s", e)

    for role_name in (EC2_ROLE_NAME, SERVICE_ROLE_NAME):
        try:
            attached = iam.list_attached_role_policies(RoleName=role_name)[
                "AttachedPolicies"
            ]
        except iam.exceptions.NoSuchEntityException:
            continue
        for p in attached:
            try:
                iam.detach_role_policy(RoleName=role_name, PolicyArn=p["PolicyArn"])
                log.info("Detached %s from %s", p["PolicyArn"], role_name)
            except ClientError as e:
                log.warning(
                    "Could not detach %s from %s: %s", p["PolicyArn"], role_name, e
                )
        try:
            iam.delete_role(RoleName=role_name)
            log.info("Deleted role %s", role_name)
        except iam.exceptions.NoSuchEntityException:
            pass
        except ClientError as e:
            log.warning("Could not delete role %s: %s", role_name, e)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "-y", "--yes", action="store_true", help="Skip the confirmation prompt."
    )
    args = parser.parse_args()

    log.info("Region: %s (hardcoded)", REGION)
    session = boto3.session.Session(region_name=REGION)
    ec2 = session.client("ec2")
    s3 = session.client("s3")
    iam = session.client("iam")

    data_bucket = None
    if INFRA_PATH.exists():
        try:
            data_bucket = json.loads(INFRA_PATH.read_text()).get("data_bucket")
        except (json.JSONDecodeError, OSError) as e:
            log.warning("Could not read data_bucket from %s: %s", INFRA_PATH, e)

    vpc_ids = find_vpc_ids(ec2)
    if not vpc_ids:
        log.info("No VPC tagged Project=%s found; only IAM resources will be cleaned.", PROJECT_TAG)

    if not args.yes:
        print(f"About to delete all Project={PROJECT_TAG} resources in {REGION}:")
        for vid in vpc_ids:
            print(f"  VPC + subnets + IGW + route table + S3 endpoint + SGs in {vid}")
        print(f"  IAM roles: {EC2_ROLE_NAME}, {SERVICE_ROLE_NAME}")
        print(f"  Instance profile: {INSTANCE_PROFILE_NAME}")
        if data_bucket:
            print(f"  S3 bucket (will be emptied + deleted): {data_bucket}")
        if INFRA_PATH.exists():
            print(f"  {INFRA_PATH.name}")
        try:
            confirm = input("Continue? [y/N] ").strip().lower()
        except EOFError:
            confirm = ""
        if confirm not in ("y", "yes"):
            log.info("Aborted.")
            return

    for vpc_id in vpc_ids:
        log.info("Tearing down VPC %s...", vpc_id)
        delete_s3_endpoint(ec2, vpc_id)
        delete_route_table(ec2, vpc_id)
        delete_subnets(ec2, vpc_id)
        delete_internet_gateways(ec2, vpc_id)
        delete_security_groups(ec2, vpc_id)
        delete_vpc(ec2, vpc_id)

    empty_and_delete_bucket(s3, data_bucket)

    delete_iam(iam)

    if INFRA_PATH.exists():
        INFRA_PATH.unlink()
        log.info("Removed %s", INFRA_PATH)

    log.info("Done.")


if __name__ == "__main__":
    main()
