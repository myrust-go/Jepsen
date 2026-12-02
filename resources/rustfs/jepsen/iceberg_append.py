"""Append one tagged row through the same Iceberg REST and S3 APIs as other writers."""

import hashlib
import json
import os
import sys
import uuid


def emit(outcome, **evidence):
    print(json.dumps({"outcome": outcome, **evidence}), flush=True)


def append(endpoint, warehouse, namespace, name, timeout):
    try:
        import pyarrow as pa
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        from pyiceberg.catalog.rest import RestCatalog
        from pyiceberg.exceptions import CommitFailedException, NoSuchNamespaceError, NoSuchTableError
        from requests.adapters import HTTPAdapter
    except ImportError:
        emit("unavailable", reason="missing-iceberg-sdk")
        return

    access_key = os.environ["RUSTFS_JEPSEN_ACCESS_KEY"]
    secret_key = os.environ["RUSTFS_JEPSEN_SECRET_KEY"]
    region = "us-east-1"
    credentials = Credentials(access_key, secret_key)

    class RustFSRequestSigner(HTTPAdapter):
        def send(self, request, **kwargs):
            kwargs["timeout"] = float(timeout)
            return super().send(request, **kwargs)

        def add_headers(self, request, **kwargs):
            # RustFS verifies the Iceberg request body hash in the SigV4 signature.
            body = request.body or b""
            if isinstance(body, str):
                body = body.encode("utf-8")
            request.headers["x-amz-content-sha256"] = hashlib.sha256(body).hexdigest()
            request.headers.pop("Connection", None)
            signed = AWSRequest(
                method=request.method, url=request.url, data=body, headers=dict(request.headers)
            )
            SigV4Auth(credentials, "s3", region).add_auth(signed)
            request.headers.update(signed.headers)

    class RustFSCatalog(RestCatalog):
        def _init_sigv4(self, session):
            session.mount(self.uri, RustFSRequestSigner())

    try:
        catalog = RustFSCatalog(
            "rustfs-jepsen",
            **{
                "uri": endpoint.rstrip("/") + "/iceberg",
                "warehouse": warehouse,
                "prefix": warehouse,
                "rest.sigv4-enabled": "true",
                "rest.signing-name": "s3",
                "rest.signing-region": region,
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                "s3.endpoint": endpoint,
                "s3.access-key-id": access_key,
                "s3.secret-access-key": secret_key,
                "s3.region": region,
                "s3.path-style-access": "true",
                "s3.connect-timeout": timeout,
                "s3.request-timeout": timeout,
            },
        )
        table = catalog.load_table((namespace, name))
        base_location = table.metadata_location
        base = table.current_snapshot()
        base_id = base.snapshot_id if base is not None else None
        operation = uuid.uuid4()
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
        row_id = operation.int & ((1 << 63) - 1)
        rows = pa.Table.from_pylist([{"id": row_id}], schema=schema)
        table.append(rows, snapshot_properties={"jepsen-operation": str(operation)})

        # PyIceberg updates the Table object from the commit response. A reload
        # could observe a competing writer, so it cannot establish our ACK.
        snapshot = table.current_snapshot()
        if (
            snapshot is None
            or snapshot.summary is None
            or snapshot.summary.additional_properties.get("jepsen-operation") != str(operation)
            or snapshot.parent_snapshot_id != base_id
            or not snapshot.manifest_list
            or table.metadata_location == base_location
        ):
            emit("unknown", reason="missing-append-acknowledgement")
            return
        emit(
            "ok",
            table_uuid=str(table.metadata.table_uuid),
            base_token=base_location,
            base_snapshot_id=base_id,
            snapshot_id=snapshot.snapshot_id,
            operation_id=str(operation),
            manifest_list=snapshot.manifest_list,
            metadata_location=table.metadata_location,
        )
    except (CommitFailedException, NoSuchNamespaceError, NoSuchTableError) as error:
        emit("rejected", reason=type(error).__name__)
    except Exception as error:
        # Preserve ambiguity after the request starts. Exception messages may
        # contain signed requests, so only the exception type enters history.
        emit("unknown", reason=type(error).__name__)


if __name__ == "__main__":
    append(*sys.argv[1:])
