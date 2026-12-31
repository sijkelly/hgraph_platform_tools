"""
How our products sign in to a Kafka broker, and why they do not use one that anybody could write to.

A credit limit or a deal that arrives over Kafka is believed, so the broker has to know who sends it.  Without sign-in
or encryption only a broker on the same computer is used.  Nothing here imports Kafka: the settings are for
``KafkaConsumer`` and ``KafkaProducer`` of ``kafka-python``.
"""

import ipaddress
import os
from typing import Any, Mapping

__all__ = ("kafka_sign_in",)

_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
_PASSWORD = {"sasl_plain_username": "KAFKA_SASL_USERNAME", "sasl_plain_password": "KAFKA_SASL_PASSWORD"}
_CLIENT_FILES = {"ssl_certfile": "KAFKA_SSL_CERTFILE", "ssl_keyfile": "KAFKA_SSL_KEYFILE"}


def _is_this_computer(broker: str) -> bool:
    host = broker.strip().rpartition(":")[0].strip("[]")
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def kafka_sign_in(brokers: str, env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Return the settings that sign in to ``brokers`` and encrypt the connection.

    ``KAFKA_SECURITY_PROTOCOL`` says how: ``SASL_SSL`` with a user name and password, or ``SSL`` with a certificate of
    our own.  No message names a password or a file, so that it can be shown on a screen.

    ``LOCAL_DEMO=true`` allows an open broker elsewhere, for a demo in containers on one computer.

    :param brokers: Comma-separated ``host:port``.
    :raises RuntimeError: If anybody could write to the broker, or the settings are incomplete.
    """
    env = os.environ if env is None else env

    def setting(name: str) -> str:
        return env.get(name, "").strip()

    def needed(names: Mapping[str, str]) -> dict[str, Any]:
        if missing := [name for name in names.values() if not setting(name)]:
            raise RuntimeError(f"KAFKA_SECURITY_PROTOCOL={protocol} needs {' and '.join(missing)}")
        return {
            option: env[name] if option == "sasl_plain_password" else setting(name) for option, name in names.items()
        }

    protocol = setting("KAFKA_SECURITY_PROTOCOL").upper() or "PLAINTEXT"
    if protocol == "PLAINTEXT":
        if ignored := [name for name in _PASSWORD.values() if setting(name)]:
            raise RuntimeError(f"{ignored[0]} is set, but not KAFKA_SECURITY_PROTOCOL=SASL_SSL, which uses it")
        is_demo = setting("LOCAL_DEMO").lower() in ("1", "true", "yes", "on")
        if is_demo or all(_is_this_computer(broker) for broker in brokers.split(",")):
            return {}
        raise RuntimeError(
            f"Anybody who can reach Kafka at {brokers} could send false messages. Set KAFKA_SECURITY_PROTOCOL to SASL_SSL "
            "with a user name and password, or to SSL with a certificate"
        )
    if protocol not in ("SASL_SSL", "SSL"):
        raise RuntimeError("KAFKA_SECURITY_PROTOCOL must be SASL_SSL or SSL, or empty for a broker on this computer")

    settings: dict[str, Any] = {"security_protocol": protocol}
    if authority := setting("KAFKA_SSL_CAFILE"):
        settings["ssl_cafile"] = authority
    if protocol == "SSL":
        return {**settings, **needed(_CLIENT_FILES)}
    mechanism = setting("KAFKA_SASL_MECHANISM").upper()
    if mechanism not in _MECHANISMS:
        raise RuntimeError(f"KAFKA_SASL_MECHANISM must be one of {', '.join(_MECHANISMS)}")
    return {**settings, "sasl_mechanism": mechanism, **needed(_PASSWORD)}
