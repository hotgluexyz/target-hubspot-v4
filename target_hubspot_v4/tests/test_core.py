"""Tests standard target features using the built-in SDK tests library."""

import datetime

from typing import Dict, Any

from hotglue_singer_sdk.testing import get_standard_target_tests

from target_hubspot_v4.target import TargetHubspotv4

SAMPLE_CONFIG: Dict[str, Any] = {
    # TODO: Initialize minimal target config
}


# Run standard built-in target tests from the SDK:
def test_standard_target_tests():
    """Run standard target tests from the SDK."""
    tests = get_standard_target_tests(
        TargetHubspotv4,
        config=SAMPLE_CONFIG,
    )
    for test in tests:
        test()


def test_communications_and_memberships_replay(tmp_path, monkeypatch):
    """Exercise generic streams, associations, and bookmarks through the CLI."""
    import json

    import requests
    from click.testing import CliRunner

    objects, associations, members = {}, set(), set()
    contacts = {"101": {"email_consent": True, "sms_consent": True}}

    def send(session, request, **kwargs):
        payload = json.loads(request.body)
        url = request.url
        if url.endswith("/communications/batch/upsert"):
            assert request.method == "POST"
            results = []
            for row in payload["inputs"]:
                assert row["idProperty"] == "hs_unique_id"
                objects[row["id"]] = row["properties"]
                results.append({"id": "9001", "objectWriteTraceId": row["objectWriteTraceId"]})
            data = {"results": results}
        elif url.endswith("/communications/9001/associations/contacts/101"):
            assert request.method == "PUT"
            assert payload == [{"associationCategory": "HUBSPOT_DEFINED", "associationTypeId": 81}]
            associations.add(("9001", "101"))
            data = {}
        elif url.endswith("/contacts/batch/update"):
            assert request.method == "POST"
            results = []
            for row in payload["inputs"]:
                contacts[row["id"]].update(row["properties"])
                results.append({"id": row["id"], "objectWriteTraceId": row["objectWriteTraceId"]})
            data = {"results": results}
        elif url.endswith("/lists/77/memberships/add"):
            assert request.method == "PUT"
            assert payload == ["101"]
            members.update(payload)
            data = {"recordIdsAdded": payload, "recordIdsMissing": []}
        else:
            raise AssertionError(f"Unexpected request: {request.method} {url}")
        response = requests.Response()
        response.status_code = 200
        response.request = request
        response.url = url
        response._content = json.dumps(data).encode()
        return response

    monkeypatch.setattr(requests.Session, "send", send)
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"access_token": "test", "token_expires": 9999999999}))
    records = {
        "communications": {
            "externalId": "activity:one",
            "properties": {"hs_unique_id": "activity:one", "hs_communication_body": "First"},
            "associations": [{
                "to": {"id": "101", "objectType": "contacts"},
                "types": [{"associationCategory": "HUBSPOT_DEFINED", "associationTypeId": 81}],
            }],
        },
        "contacts": {"externalId": "contact:101", "properties": {"id": "101", "marker": True}},
        "list_memberships": {"externalId": "member:77:101", "list_id": "77", "record_id": "101"},
    }
    for body in ["First", "First + reply"]:
        records["communications"]["properties"]["hs_communication_body"] = body
        lines = []
        for stream, record in records.items():
            lines.extend([
                {"type": "SCHEMA", "stream": stream,
                 "schema": {"type": "object", "properties": {
                     key: {"type": "object" if isinstance(value, dict) else
                           "array" if isinstance(value, list) else "string"}
                     for key, value in record.items()
                 }}, "key_properties": ["externalId"]},
                {"type": "RECORD", "stream": stream, "record": record},
            ])
        result = CliRunner().invoke(
            TargetHubspotv4.cli, ["--config", str(config)],
            input="\n".join(json.dumps(line) for line in lines) + "\n",
        )
        assert result.exit_code == 0, result.output
        state = json.loads(result.stdout.splitlines()[-1])
        for stream, record in records.items():
            assert state["summary"][stream]["success"] == 1
            assert state["summary"][stream]["fail"] == 0
            bookmark = state["bookmarks"][stream][0]
            assert bookmark["externalId"] == record["externalId"]
            assert bookmark["id"] == {
                "communications": "9001", "contacts": "101", "list_memberships": "77:101"
            }[stream]
    assert objects == {"activity:one": {
        "hs_unique_id": "activity:one", "hs_communication_body": "First + reply"
    }}
    assert associations == {("9001", "101")}
    assert members == {"101"}
    assert contacts == {"101": {"email_consent": True, "sms_consent": True, "marker": True}}
