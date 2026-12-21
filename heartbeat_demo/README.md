# Heartbeat demo for feature/fault-tolerance

Place this folder beside src/ in the project containing src/failure_detector.py.
Run both PowerShell commands from the project root in separate VS Code terminals.
The commands use the project's existing virtual environment.

1. Start node-2 with `.\.venv\Scripts\python.exe -m heartbeat_demo.receiver`.
2. Start node-1 with `.\.venv\Scripts\python.exe -m heartbeat_demo.sender`.
3. After two acknowledgements, press Ctrl+C in the sender terminal only.
4. Look for one TIMEOUT in the receiver about 3 seconds after the last heartbeat.
5. Restart the sender. Look for RESUMED and fresh acknowledgements.
6. Stop both with Ctrl+C.

The receiver starts monitoring after its first valid heartbeat to allow manual startup.
It checks the timer every 50 ms. The reported gap starts at the last heartbeat,
not at Ctrl+C. Suspecting a failure does not prove a crash.

This demo uses localhost only, fixed IDs and term 1. It has no election, log
replication or recovery. During integration, use the consensus team's shared
AppendEntries handler and election timer. Remove the demo transport and fixed
term check. Only valid leader messages should refresh the timer.

The two *_pb2*.py modules are generated. To regenerate from the project root
with the installed grpcio-tools, run the following command.

    python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. heartbeat_demo/heartbeat.proto

Tested with grpcio and grpcio-tools 1.86.1, protobuf 7.37.1.
