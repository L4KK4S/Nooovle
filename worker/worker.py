"""Worker du pipeline : consomme la queue SQS, analyse le fichier S3, écrit le résultat dans DynamoDB.

Contrat : voir docs/CONTRAT.md (source de vérité partagée avec l'API).
"""

import hashlib
import json
import logging
import os
import signal
import time
from datetime import UTC, datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from prometheus_client import Counter, Histogram, start_http_server

BUCKET_NAME = os.environ.get("BUCKET_NAME", "uploads")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "jobs")
TABLE_NAME = os.environ.get("TABLE_NAME", "results")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "9100"))
SECRETS_DIR = os.environ.get("SECRETS_DIR", "/run/secrets")

logging.basicConfig(level=logging.INFO, format="%(asctime)s worker %(levelname)s %(message)s")
log = logging.getLogger("worker")

JOBS_PROCESSED = Counter("jobs_processed_total", "Jobs traités avec succès (status DONE)")
JOBS_FAILED = Counter("jobs_failed_total", "Jobs en échec (FAILED définitif ou erreur à retenter)")
PROCESSING_SECONDS = Histogram("job_processing_seconds", "Durée de traitement d'un message SQS")


class PermanentError(Exception):
    """Erreur définitive (fichier absent...) : inutile de réessayer le message."""


running = True


def stop(signum, _frame):
    """SIGTERM (docker stop, rolling update) : on finit le message en cours puis on sort."""
    global running
    log.info("signal %s reçu, arrêt après le message en cours", signum)
    running = False


def read_secret(name, env_var):
    """Lit un Docker secret (/run/secrets/<name>), sinon la variable d'environnement."""
    try:
        with open(os.path.join(SECRETS_DIR, name), encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return os.environ.get(env_var)


def aws(service, kind="client"):
    """Crée un client (ou une ressource) boto3 pointant vers Floci."""
    factory = boto3.client if kind == "client" else boto3.resource
    return factory(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=read_secret("aws_access_key_id", "AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=read_secret("aws_secret_access_key", "AWS_SECRET_ACCESS_KEY"),
        config=Config(connect_timeout=2, read_timeout=15, retries={"max_attempts": 2}),
    )


def compute_stats(data):
    """Calcule les statistiques du contrat pour le contenu `data` (bytes)."""
    text = data.decode("utf-8", errors="replace")
    return {
        "lines": len(text.splitlines()),
        "words": len(text.split()),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def now_iso():
    return datetime.now(UTC).isoformat()


def filename_from_key(key):
    """`<job_id>/<filename>` -> `<filename>`."""
    return key.split("/", 1)[1] if "/" in key else key


def process(body, s3, table):
    """Traite un message SQS. Lève PermanentError si le job ne pourra jamais réussir."""
    msg = json.loads(body)  # JSON invalide => JSONDecodeError : le message sera retenté puis ira en DLQ
    job_id, bucket, key = msg["job_id"], msg["bucket"], msg["key"]
    try:
        data = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            raise PermanentError(f"fichier introuvable : {key}") from exc
        raise  # autre erreur S3 : probablement temporaire => retry
    item = {
        "job_id": job_id,
        "status": "DONE",
        "filename": filename_from_key(key),
        "submitted_at": msg.get("submitted_at"),
        "processed_at": now_iso(),
        **compute_stats(data),
    }
    if item["submitted_at"] is None:
        del item["submitted_at"]  # DynamoDB refuse les valeurs None
    table.put_item(Item=item)  # remplace l'item PENDING


def mark_failed(body, error, table):
    """Écrit l'item FAILED (le message est valide : PermanentError n'arrive qu'après le décodage JSON)."""
    msg = json.loads(body)
    item = {
        "job_id": msg["job_id"],
        "status": "FAILED",
        "filename": filename_from_key(msg["key"]),
        "processed_at": now_iso(),
        "error": error,
    }
    if msg.get("submitted_at"):
        item["submitted_at"] = msg["submitted_at"]
    table.put_item(Item=item)


def handle(message, sqs, queue_url, s3, table):
    """Traite un message et décide de son sort : supprimé, FAILED, ou retenté (→ DLQ)."""
    receipt = message["ReceiptHandle"]
    body = message.get("Body", "")

    def retry_now(reason):
        """Rend le message immédiatement re-livrable ; après 3 réceptions SQS l'envoie en DLQ."""
        JOBS_FAILED.inc()
        log.error("message à retenter : %s", reason)
        try:
            sqs.change_message_visibility(QueueUrl=queue_url, ReceiptHandle=receipt, VisibilityTimeout=0)
        except Exception as exc:  # noqa: BLE001
            log.error("change_message_visibility impossible : %s", exc)

    def delete():
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt)

    try:
        with PROCESSING_SECONDS.time():
            process(body, s3, table)
    except PermanentError as exc:
        try:
            mark_failed(body, str(exc), table)
            delete()
            JOBS_FAILED.inc()
            log.warning("job FAILED : %s", exc)
        except Exception as exc2:  # noqa: BLE001
            retry_now(f"écriture FAILED impossible : {exc2}")
    except Exception as exc:  # noqa: BLE001  (le worker ne doit jamais planter à cause d'un message)
        retry_now(repr(exc))
    else:
        try:
            delete()
            JOBS_PROCESSED.inc()
            log.info("job traité : %s", message.get("MessageId"))
        except Exception as exc:  # noqa: BLE001
            retry_now(f"delete_message impossible : {exc}")


def get_queue_url(sqs):
    """Attend que la queue existe (l'init infra peut être en retard au démarrage)."""
    while running:
        try:
            return sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
        except Exception as exc:  # noqa: BLE001
            log.warning("queue %s indisponible (%s), nouvel essai dans 2 s", QUEUE_NAME, exc)
            time.sleep(2)
    return None


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    start_http_server(METRICS_PORT)
    sqs, s3 = aws("sqs"), aws("s3")
    table = aws("dynamodb", "resource").Table(TABLE_NAME)
    queue_url = get_queue_url(sqs)
    log.info("en écoute sur %s, métriques sur :%d", queue_url, METRICS_PORT)
    while running:
        try:
            resp = sqs.receive_message(
                QueueUrl=queue_url, WaitTimeSeconds=10, MaxNumberOfMessages=5
            )
        except Exception as exc:  # noqa: BLE001  (Floci indisponible...)
            log.warning("receive_message a échoué (%s), nouvel essai dans 2 s", exc)
            time.sleep(2)
            continue
        for message in resp.get("Messages", []):
            handle(message, sqs, queue_url, s3, table)
    log.info("arrêt propre")


if __name__ == "__main__":
    main()
