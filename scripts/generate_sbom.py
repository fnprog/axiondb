#!/usr/bin/env python3
"""Generate a deterministic CycloneDX 1.5 JSON SBOM from Cargo.lock.

Every locked package is emitted with its name, version, Cargo source and
checksum (when present), and license "NOASSERTION". Output is sorted and has
no wall-clock data unless SOURCE_DATE_EPOCH is set, so reruns are byte-identical.
"""

import argparse
import hashlib
import json
import os
import sys
import tomllib
import urllib.parse
import uuid
from datetime import datetime, timezone


def iso_timestamp():
    epoch = os.environ.get("SOURCE_DATE_EPOCH", "0")
    try:
        seconds = int(epoch)
    except ValueError:
        raise SystemExit(f"generate_sbom: error: invalid SOURCE_DATE_EPOCH: {epoch}")
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def component_for(pkg, refs):
    name = str(pkg["name"])
    version = str(pkg["version"])
    source = pkg.get("source")
    checksum = pkg.get("checksum")
    purl = "pkg:cargo/{name}@{version}".format(
        name=urllib.parse.quote(name, safe=""),
        version=urllib.parse.quote(version, safe=""),
    )
    bom_ref = purl
    if bom_ref in refs:
        digest = hashlib.sha256(f"{source or ''}:{checksum or ''}".encode()).hexdigest()[:12]
        bom_ref = f"{purl}#{digest}"
    refs.add(bom_ref)
    comp = {
        "type": "library",
        "bom-ref": bom_ref,
        "name": name,
        "version": version,
        "purl": purl,
        "licenses": [{"expression": "NOASSERTION"}],
        "properties": [
            {"name": "cargo.source", "value": source or "local"},
            {"name": "cargo.checksum", "value": checksum or "none"},
        ],
    }
    if checksum:
        comp["hashes"] = [{"alg": "SHA-256", "content": checksum}]
    return comp


def generate(lock_path, name, version):
    try:
        with open(lock_path, "rb") as fh:
            lock = tomllib.load(fh)
    except OSError as exc:
        raise SystemExit(f"generate_sbom: error: cannot read {lock_path}: {exc}")
    except tomllib.TOMLDecodeError as exc:
        raise SystemExit(f"generate_sbom: error: invalid Cargo.lock: {exc}")

    packages = sorted(
        lock.get("package", []),
        key=lambda p: (
            str(p.get("name", "")),
            str(p.get("version", "")),
            str(p.get("source", "")),
            str(p.get("checksum", "")),
        ),
    )
    refs = set()
    components = [component_for(pkg, refs) for pkg in packages]
    canonical = json.dumps(components, sort_keys=True, separators=(",", ":")).encode()
    serial = uuid.UUID(bytes=hashlib.sha256(canonical).digest()[:16], version=4)
    return {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "serialNumber": f"urn:uuid:{serial}",
        "metadata": {
            "timestamp": iso_timestamp(),
            "tools": {
                "components": [
                    {
                        "type": "application",
                        "name": "generate_sbom.py",
                        "version": "1.0.0",
                    }
                ]
            },
            "component": {
                "type": "application",
                "name": name,
                "version": version,
            },
        },
        "components": components,
    }


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lockfile", default="Cargo.lock", help="path to Cargo.lock")
    parser.add_argument("--name", default="axiondb", help="root component name")
    parser.add_argument("--version", default="0.0.0", help="root component version")
    parser.add_argument("--output", "-o", default="-", help="output path or '-' for stdout")
    args = parser.parse_args(argv)

    sbom = generate(args.lockfile, args.name, args.version)
    text = json.dumps(sbom, indent=2, ensure_ascii=False) + "\n"
    if args.output == "-":
        sys.stdout.write(text)
    else:
        with open(args.output, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)


if __name__ == "__main__":
    main(sys.argv[1:])
