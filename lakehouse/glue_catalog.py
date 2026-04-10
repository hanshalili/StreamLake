"""
Glue Catalog Setup Helper
=========================
Verifies and optionally creates the Stream Lake Glue database.
Run this before deploying Flink jobs to ensure the catalog is ready.

Usage:
    python lakehouse/glue_catalog.py --action verify
    python lakehouse/glue_catalog.py --action create
    python lakehouse/glue_catalog.py --action list-tables
"""
from __future__ import annotations

import argparse
import os
import sys
import logging

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

DATABASE_NAME = os.environ.get("GLUE_DATABASE", "stream_lake-dev")
AWS_REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


def get_glue_client():
    return boto3.client("glue", region_name=AWS_REGION)


def verify_database(glue) -> bool:
    try:
        response = glue.get_database(Name=DATABASE_NAME)
        db = response["Database"]
        log.info("Database '%s' exists. Location: %s", db["Name"], db.get("LocationUri", "N/A"))
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "EntityNotFoundException":
            log.warning("Database '%s' does not exist.", DATABASE_NAME)
            return False
        raise


def create_database(glue) -> None:
    try:
        glue.create_database(
            DatabaseInput={
                "Name": DATABASE_NAME,
                "Description": "Stream Lake Iceberg metastore (bronze/silver/gold)",
            }
        )
        log.info("Created Glue database '%s'.", DATABASE_NAME)
    except ClientError as e:
        if e.response["Error"]["Code"] == "AlreadyExistsException":
            log.info("Database '%s' already exists.", DATABASE_NAME)
        else:
            raise


def list_tables(glue) -> None:
    try:
        paginator = glue.get_paginator("get_tables")
        tables = []
        for page in paginator.paginate(DatabaseName=DATABASE_NAME):
            tables.extend(page["TableList"])

        if not tables:
            log.info("No tables found in database '%s'.", DATABASE_NAME)
            return

        log.info("Tables in '%s':", DATABASE_NAME)
        for table in tables:
            log.info(
                "  %-40s  Location: %s",
                table["Name"],
                table.get("StorageDescriptor", {}).get("Location", "N/A"),
            )
    except ClientError as e:
        if e.response["Error"]["Code"] == "EntityNotFoundException":
            log.error("Database '%s' not found.", DATABASE_NAME)
            sys.exit(1)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream Lake Glue Catalog Helper")
    parser.add_argument(
        "--action",
        choices=["verify", "create", "list-tables"],
        default="verify",
        help="Action to perform (default: verify)",
    )
    args = parser.parse_args()

    glue = get_glue_client()

    if args.action == "verify":
        exists = verify_database(glue)
        sys.exit(0 if exists else 1)

    elif args.action == "create":
        create_database(glue)
        list_tables(glue)

    elif args.action == "list-tables":
        list_tables(glue)


if __name__ == "__main__":
    main()
