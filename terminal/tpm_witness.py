#!/usr/bin/env python3
"""Linux TPM 2.0 witness invoked by terminal.pos through DEVICE_WITNESS."""
import base64
import fcntl
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile


def tpm(command, *args):
    subprocess.run([command, *args], check=True, capture_output=True, timeout=3)


def read_counter(nv, authorization, path):
    tpm("tpm2_nvread", "-C", nv, "-P", authorization, "-s", "8", "-o", path, nv)
    raw = path.read_bytes()
    if len(raw) != 8:
        raise ValueError("unexpected TPM counter size")
    return int.from_bytes(raw, "big")


def witness(operation, request):
    config_path = Path(os.environ["LEDGER_TPM_CONFIG"])
    config = json.loads(config_path.read_text())
    identity = tuple(request[k] for k in ("terminal", "incarnation", "store"))
    if identity != tuple(config[k] for k in ("terminal", "incarnation", "store")):
        raise ValueError("terminal does not match TPM provisioning")
    nv, key = config["nv_index"], config["key_handle"]
    nv_auth, key_auth = "file:" + config["nv_auth_file"], "file:" + config["key_auth_file"]
    lock_path = config["lock_file"]
    with open(lock_path, "a") as lock, tempfile.TemporaryDirectory() as directory:
        fcntl.flock(lock, fcntl.LOCK_EX)
        temporary = Path(directory)
        public = temporary / "public.der"
        tpm("tpm2_readpublic", "-c", key, "-f", "der", "-o", public)
        device_key = base64.b64encode(public.read_bytes()).decode()
        if device_key != config["device_key"]:
            raise ValueError("TPM signing key does not match provisioning")
        baseline = config["counter_baseline"]
        counter_file = temporary / "counter"
        counter = read_counter(nv, nv_auth, counter_file) - baseline
        if operation == "read":
            return {"counter": counter, "device_key": device_key}
        if operation != "advance" or request["expected"] != counter:
            raise ValueError("TPM counter differs from journal")
        if not 0 <= counter < 2**63 - 2:
            raise ValueError("TPM counter out of range")
        message = base64.b64decode(request["message"], validate=True)
        parts = message.decode().split("\n")
        state = len(parts) == 6 and parts[0] == "ledger-state-v1"
        action = (len(parts) == 13 and parts[0] == "ledger-device-v1"
                  and parts[8] in ("gift_card_offline", "allowance_release"))
        if (not (state or action) or tuple(parts[1:4]) != identity
                or parts[4] != str(counter + 1) or not re.fullmatch(r"[0-9a-f]{64}", parts[-1])):
            raise ValueError("message does not match terminal, counter or device action")
        message_file = temporary / "message"
        signature_file = temporary / "signature"
        message_file.write_bytes(message)
        tpm("tpm2_sign", "-c", key, "-p", key_auth, "-g", "sha256", "-f", "plain",
            "-o", signature_file, message_file)
        signature = base64.b64encode(signature_file.read_bytes()).decode()
        tpm("tpm2_nvincrement", "-C", nv, "-P", nv_auth, nv)
        if read_counter(nv, nv_auth, counter_file) - baseline != counter + 1:
            raise ValueError("TPM counter did not advance exactly once")
        return {"counter": counter + 1, "signature": signature}


if __name__ == "__main__":
    os.umask(0o077)
    try:
        print(json.dumps(witness(sys.argv[1], json.load(sys.stdin))))
    except (OSError, ValueError, KeyError, TypeError, IndexError, subprocess.SubprocessError):
        sys.exit("TPM witness failed; check device provisioning and reconcile the journal")
