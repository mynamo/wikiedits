import base64
import json

from fastapi.testclient import TestClient

from wikiedits_api.main import app

client = TestClient(app)


def test_decode_key_hex():
    key = "enwiki:Some_Article"
    resp = client.post("/decode/kafka", json={"key": key.encode().hex()})
    assert resp.status_code == 200
    assert resp.json() == {"key": key}


def test_decode_value_hex_json():
    payload = {"type": "edit", "wiki": "enwiki", "title": "A"}
    value_hex = json.dumps(payload).encode().hex()
    resp = client.post("/decode/kafka", json={"value": value_hex})
    assert resp.status_code == 200
    assert resp.json() == {"value": payload}


def test_decode_key_and_value_base64():
    key = "dewiki:Portal:Mythologie/Sichtung"
    payload = {"type": "edit", "wiki": "dewiki"}
    body = {
        "key": base64.b64encode(key.encode()).decode(),
        "value": base64.b64encode(json.dumps(payload).encode()).decode(),
        "encoding": "base64",
    }
    resp = client.post("/decode/kafka", json=body)
    assert resp.status_code == 200
    assert resp.json() == {"key": key, "value": payload}


def test_decode_non_json_value_returns_raw_text():
    resp = client.post("/decode/kafka", json={"value": "not json".encode().hex()})
    assert resp.status_code == 200
    assert resp.json() == {"value": "not json"}


def test_decode_missing_key_and_value_400():
    resp = client.post("/decode/kafka", json={})
    assert resp.status_code == 400


def test_decode_bad_hex_400():
    resp = client.post("/decode/kafka", json={"key": "zz"})
    assert resp.status_code == 400


def test_decode_unsupported_encoding_400():
    resp = client.post("/decode/kafka", json={"key": "61", "encoding": "base32"})
    assert resp.status_code == 400
