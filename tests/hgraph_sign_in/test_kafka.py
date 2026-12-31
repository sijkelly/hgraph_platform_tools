"""A broker that anybody could write to is refused."""

import pytest

from hgraph_sign_in.kafka import kafka_sign_in

BROKERS = "broker1.example:9093,broker2.example:9093"
PASSWORD = {
    "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
    "KAFKA_SASL_MECHANISM": "scram-sha-512",
    "KAFKA_SASL_USERNAME": "oms",
    "KAFKA_SASL_PASSWORD": " pass word ",
}
CERTIFICATE = {
    "KAFKA_SECURITY_PROTOCOL": "ssl",
    "KAFKA_SSL_CERTFILE": "/secret/oms.pem",
    "KAFKA_SSL_KEYFILE": "/secret/oms.key",
}


def test_a_user_name_and_password():
    assert kafka_sign_in(BROKERS, {**PASSWORD, "KAFKA_SSL_CAFILE": "/ca.pem"}) == {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": "oms",
        "sasl_plain_password": " pass word ",
        "ssl_cafile": "/ca.pem",
    }


def test_a_certificate():
    assert kafka_sign_in(BROKERS, CERTIFICATE) == {
        "security_protocol": "SSL",
        "ssl_certfile": "/secret/oms.pem",
        "ssl_keyfile": "/secret/oms.key",
    }


@pytest.mark.parametrize("brokers", ["localhost:9092", "127.0.0.1:9092,localhost:9093", "[::1]:9092"])
def test_an_open_broker_on_this_computer_is_used(brokers):
    assert kafka_sign_in(brokers, {}) == {}


@pytest.mark.parametrize("brokers", [BROKERS, "localhost:9092,broker:9092", "10.0.0.5:9092", "localhost.example:1", ""])
@pytest.mark.parametrize("demo", ["", "false", "perhaps"])
def test_an_open_broker_elsewhere_is_refused(brokers, demo):
    with pytest.raises(RuntimeError, match="KAFKA_SECURITY_PROTOCOL"):
        kafka_sign_in(brokers, {"LOCAL_DEMO": demo})


def test_a_demo_in_containers_may_use_one():
    assert kafka_sign_in("kafka:9092", {"LOCAL_DEMO": "true"}) == {}


@pytest.mark.parametrize(
    "env,problem",
    [
        (
            {**PASSWORD, "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT"},
            "must be SASL_SSL or SSL",
        ),  # the password unencrypted
        ({**PASSWORD, "KAFKA_SECURITY_PROTOCOL": ""}, "is set, but not"),
        ({**PASSWORD, "KAFKA_SASL_MECHANISM": ""}, "KAFKA_SASL_MECHANISM must be"),
        ({**PASSWORD, "KAFKA_SASL_PASSWORD": " "}, "needs KAFKA_SASL_PASSWORD"),
        ({**CERTIFICATE, "KAFKA_SSL_KEYFILE": ""}, "needs KAFKA_SSL_KEYFILE"),
        ({"KAFKA_SECURITY_PROTOCOL": "SSL"}, "KAFKA_SSL_CERTFILE and KAFKA_SSL_KEYFILE"),
    ],
)
def test_incomplete_settings_are_refused_without_naming_a_secret(env, problem):
    with pytest.raises(RuntimeError, match=problem) as refusal:
        kafka_sign_in("localhost:9092", env)
    assert "pass word" not in str(refusal.value) and "/secret" not in str(refusal.value)
