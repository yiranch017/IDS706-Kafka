import os


def database_url():
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is required")
    return url


def kafka_config():
    config = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")}
    for env, setting in (("KAFKA_SECURITY_PROTOCOL", "security.protocol"),
                         ("KAFKA_SASL_MECHANISM", "sasl.mechanism"),
                         ("KAFKA_SASL_USERNAME", "sasl.username"),
                         ("KAFKA_SASL_PASSWORD", "sasl.password")):
        if os.getenv(env):
            config[setting] = os.environ[env]
    return config


TOPIC = os.getenv("KAFKA_TOPIC", "app-events")
