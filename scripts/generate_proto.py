"""Regenerate the Python protobuf and gRPC packages from repository schemas."""

from pathlib import Path


def main() -> None:
    try:
        from grpc_tools import protoc
    except ImportError as error:
        raise SystemExit("Install requirements-dev.txt before generating protobufs.") from error

    root = Path(__file__).resolve().parents[1]
    status = protoc.main([
        "protoc",
        f"--proto_path={root}",
        f"--python_out={root}",
        f"--grpc_python_out={root}",
        str(root / "proto" / "auction.proto"),
        str(root / "proto" / "cluster.proto"),
    ])
    if status:
        raise SystemExit(f"Protobuf generation failed (protoc exit status {status}).")


if __name__ == "__main__":
    main()
