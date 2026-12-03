"""Bounded GET-only retrieval of three retained rolling inputs."""
import argparse
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import zipfile
from urllib.parse import urlparse

from trading_desk.bounded_http import BoundedHTTPExchange
from trading_desk.http import HttpSettings, build_session
from scripts.prepare_rolling_etf_publication import verify_retained_inputs

MAX_ZIP = 40_000_000
FILES = {"dashboard-snapshot.json": ("snapshot", 20_000_000),
         "reports/phase0/latest-manifest.json": ("manifest", 2_000_000),
         "history-bundle.json": ("history_bundle", 40_000_000)}


def unpack(raw, binding):
    if not 0 < len(raw) <= MAX_ZIP:
        raise ValueError("rolling_input_archive_limit")
    result = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        entries = archive.infolist()
        if len(entries) > 4096 or len({e.filename for e in entries}) != len(entries):
            raise ValueError("rolling_input_archive_entries")
        for entry in entries:
            name = entry.filename
            if name.startswith("/") or "\\" in name or ".." in PurePosixPath(name).parts:
                raise ValueError("rolling_input_archive_path")
            if name not in FILES:
                continue
            field, limit = FILES[name]
            if entry.flag_bits & 1 or not 0 < entry.file_size <= limit:
                raise ValueError("rolling_input_expanded_limit")
            with archive.open(entry) as stream:
                body = stream.read(limit + 1)
            if len(body) != entry.file_size:
                raise ValueError("rolling_input_expanded_limit")
            result[field] = body
    if len(result) != len(FILES):
        raise ValueError("rolling_input_missing")
    verify_retained_inputs(binding, **result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--artifact-id", required=True)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if any(not re.fullmatch(r"[0-9]{1,12}", v) for v in (args.run_id, args.artifact_id)):
        raise ValueError("rolling_input_id_invalid")
    if args.output.exists() or args.binding.stat().st_size > 4096:
        raise ValueError("rolling_input_destination_or_binding")
    binding = json.loads(args.binding.read_bytes())
    session = build_session(HttpSettings(total_retries=0))
    session.trust_env = False
    session.auth = None
    exchange = BoundedHTTPExchange(session)
    def get(url, *, auth=False, limit=16384):
        response = exchange.request("GET", url, max_bytes=limit, chunk_size=65536,
            max_chunks=limit // 65536 + 2, deadline_seconds=20,
            headers={"Authorization": "Bearer " + os.environ["GH_TOKEN"]} if auth else {})
        return response
    try:
        endpoint = "https://api.github.com/repos/xiaoker/flow/actions/artifacts/" + args.artifact_id
        response = get(endpoint, auth=True)
        if response.status != 200:
            raise ValueError("rolling_input_metadata_unavailable")
        metadata = json.loads(response.content)
        if (metadata.get("id") != int(args.artifact_id) or metadata.get("expired") is not False
                or metadata.get("workflow_run", {}).get("id") != int(args.run_id)
                or metadata.get("name") != "market-data-" + args.run_id
                or type(metadata.get("size_in_bytes")) is not int
                or not 0 < metadata["size_in_bytes"] <= MAX_ZIP):
            raise ValueError("rolling_input_metadata_mismatch")
        response = get(endpoint + "/zip", auth=True)
        location = response.headers.get("Location", "")
        parsed = urlparse(location)
        if (response.status != 302 or parsed.scheme != "https" or not parsed.hostname
                or not parsed.hostname.endswith((".blob.core.windows.net", ".githubusercontent.com"))
                or parsed.username or parsed.password or parsed.port not in (None, 443) or parsed.fragment):
            raise ValueError("rolling_input_origin_invalid")
        response = get(location, limit=MAX_ZIP)
        if response.status != 200:
            raise ValueError("rolling_input_download_failed")
        values = unpack(response.content, binding)
    finally:
        session.close()
    args.output.mkdir(parents=True)
    for name, (field, _) in FILES.items():
        path = args.output / name
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(values[field])


if __name__ == "__main__":
    main()
