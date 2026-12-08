# 📜 Contrat d'interface — v1

> Source de vérité partagée par l'API, le worker, la plateforme et la CI.
> Validé dans l'issue #9 « Contrat d'interface v1 ». Toute modification ultérieure passe par
> une PR relue par les rôles concernés.
>
> Validé par : API ☐ · Worker ☐ · Plateforme ☐ · CI & Ops ☐

## Ressources AWS (Floci)

| Élément | Valeur |
|---|---|
| Endpoint (dans le réseau Docker) | `http://floci:4566` |
| Région | `us-east-1` |
| Bucket S3 | `uploads` |
| Queue SQS | `jobs` |
| Dead-letter queue | `jobs-dlq`, `maxReceiveCount=3` (RedrivePolicy sur `jobs`) |
| Table DynamoDB | `results`, clé de partition `job_id` (type `S`), `PAY_PER_REQUEST` |
| Clé S3 d'un fichier | `<job_id>/<filename>` (`filename` passé dans `secure_filename`, `fichier` s'il est vide) |

Les ressources sont créées par `infra/init/init-aws.sh` (service `init`), de façon **idempotente** :
le script peut être relancé sans erreur.

## Message SQS (JSON, publié par l'API)

| Champ | Type | Description |
|---|---|---|
| `job_id` | string (UUID v4, 36 caractères) | identifiant du job |
| `bucket` | string | bucket S3 du fichier (`uploads`) |
| `key` | string | clé S3 du fichier (`<job_id>/<filename>`) |
| `submitted_at` | string (ISO 8601, UTC) | date de dépôt |

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "bucket": "uploads",
  "key": "550e8400-e29b-41d4-a716-446655440000/rapport.txt",
  "submitted_at": "2026-12-08T14:30:00.123456+00:00"
}
```

Le nom du fichier n'est pas dans le message : le worker le déduit de `key` (partie après le `/`).

## Item DynamoDB (`results`)

| Attribut | Type | Écrit par | Remarque |
|---|---|---|---|
| `job_id` | S | API puis worker | clé de partition |
| `status` | S | API puis worker | valeurs possibles : `PENDING` (API), `DONE` ou `FAILED` (worker) |
| `filename` | S | API puis worker | nom du fichier (après `secure_filename`) |
| `submitted_at` | S | API (recopié par le worker depuis le message) | ISO 8601, UTC |
| `processed_at` | S | worker | ISO 8601, UTC, fin du traitement (`DONE` ou `FAILED`) |
| `lines` | N | worker | si `DONE` : nombre de lignes (`str.splitlines`) |
| `words` | N | worker | si `DONE` : nombre de mots (`str.split`) |
| `bytes` | N | worker | si `DONE` : taille en octets |
| `sha256` | S | worker | si `DONE` : empreinte SHA-256 hexadécimale du contenu brut |
| `error` | S | worker | si `FAILED` : cause, par ex. `fichier introuvable : <key>` |

Le contenu est décodé en UTF-8 avec `errors="replace"` : un fichier binaire ne fait jamais planter le worker.
Le worker écrit l'item complet (`put_item`), il remplace l'item `PENDING`.

## API HTTP (port 8000)

| Route | Requête | Réponses |
|---|---|---|
| `POST /upload` | `multipart/form-data`, champ `file`, 10 Mo max | `202 {"job_id": "<uuid>"}` · `400 {"error": "champ multipart 'file' manquant"}` · `413` si > 10 Mo · `500 {"error": "..."}` si S3, DynamoDB ou SQS échoue |
| `GET /status/<job_id>` | — | `200` avec l'item DynamoDB en JSON (nombres en entiers) · `404 {"error": "job inconnu"}` |
| `GET /healthz` | — | `200 {"status": "ok", "version": "<APP_VERSION>"}` si Floci répond (`head_bucket`) · `503 {"status": "error"}` sinon |
| `GET /metrics` | — | `200`, format texte Prometheus |

Ordre imposé dans `POST /upload` : **1.** `put_object` S3 → **2.** `put_item` DynamoDB (`PENDING`)
→ **3.** `send_message` SQS → **4.** métriques → **5.** réponse `202`.
Ainsi, le worker ne reçoit jamais un message dont le fichier ou l'item n'existe pas encore.

Exemple de `GET /status/<job_id>` sur un job terminé :

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "DONE",
  "filename": "rapport.txt",
  "submitted_at": "2026-12-08T14:30:00.123456+00:00",
  "processed_at": "2026-12-08T14:30:01.456789+00:00",
  "lines": 5,
  "words": 57,
  "bytes": 328,
  "sha256": "881c4e76c01f57ad5ed3993cb1c952909feee7f40f40e860605b99e775f29810"
}
```

## Gestion des erreurs du worker

Réception : long polling (`WaitTimeSeconds=10`, `MaxNumberOfMessages=5`).
Le worker ne doit **jamais** planter à cause d'un message.

| Cas | Décision |
|---|---|
| Succès | item `DONE` avec les statistiques, `delete_message`, `jobs_processed_total` +1 |
| Fichier S3 absent (`NoSuchKey`) | erreur définitive (`PermanentError`) : item `FAILED` avec `error`, `delete_message`, `jobs_failed_total` +1 |
| Message illisible (JSON invalide) ou erreur temporaire | `change_message_visibility(VisibilityTimeout=0)` pour un nouvel essai immédiat, `jobs_failed_total` +1. Après 3 réceptions, SQS déplace le message dans `jobs-dlq` |
| `SIGTERM` (`docker stop`, rolling update) | le message en cours est terminé, puis arrêt propre (`stop_grace_period: 15s`) |

## Métriques Prometheus

| Service | Port | Métriques |
|---|---|---|
| API | `8000` (`/metrics`) | `uploads_total` (Counter) · `http_requests_total` (Counter, labels `route` et `code`) · `upload_bytes` (Histogram, buckets de 100 o à 10 Mo) |
| Worker | `9100` (`/metrics`) | `jobs_processed_total` (Counter) · `jobs_failed_total` (Counter) · `job_processing_seconds` (Histogram) |

- `route` = règle Flask (`/status/<job_id>`, pas l'URL réelle), ou `unknown` ; `code` = code HTTP en texte (`"202"`).
- Prometheus scrape `api:8000` et `worker:9100` (jobs `api` et `worker`).
- Le dashboard Grafana (`observability/grafana/dashboards/pipeline.json`) s'appuie sur ces noms.

## Configuration commune

| Variable | Défaut | Utilisée par |
|---|---|---|
| `AWS_ENDPOINT_URL` | `http://floci:4566` | api, worker, init |
| `AWS_DEFAULT_REGION` | `us-east-1` | api, worker, init |
| `BUCKET_NAME` | `uploads` | api, worker, init |
| `QUEUE_NAME` | `jobs` (la DLQ s'appelle `${QUEUE_NAME}-dlq`) | api, worker, init |
| `TABLE_NAME` | `results` | api, worker, init |
| `METRICS_PORT` | `9100` | worker |
| `SECRETS_DIR` | `/run/secrets` | api, worker |
| `APP_VERSION` | `dev` (build arg `${TAG:-1.0.0}`) | api (renvoyée par `/healthz`) |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `test` / `test`, **compose uniquement** | api, worker, init |

**Secrets** : Docker secrets `aws_access_key_id` et `aws_secret_access_key` (Swarm uniquement,
`external: true`, créés par `scripts/swarm-up.sh`), consommés par `api`, `worker` et `init`.
Ils sont lus dans `/run/secrets/<nom>`. Si le fichier est absent (mode compose), on utilise la variable
d'environnement correspondante (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`).
Aucun secret ne figure dans `stack.yml`, dans les images ou dans les logs.

## Réseaux, ports et volumes

| Service | Réseau(x) | Port interne | Port publié |
|---|---|---|---|
| `api` | `front`, `back` | `8000` | `8000` |
| `worker` | `back` | `9100` (métriques) | aucun |
| `floci` | `back` | `4566` | `127.0.0.1:4566` (compose uniquement, débogage) |
| `init` | `back` | — | aucun |
| `prometheus` | `front`, `back` | `9090` | `9090` |
| `grafana` | `front` | `3000` | `3000` |
| `portainer` (Swarm) | `front` | `9000` | `9000` |

- `api` et `prometheus` sont les seuls ponts entre `front` et `back`. Le worker et Floci ne sont **jamais** sur `front`.
- Named volumes : `floci-data` (`FLOCI_STORAGE_MODE=persistent`), `prometheus-data`, `grafana-data` (+ `portainer-data` en Swarm).
- Durcissement de `api` et `worker` : `user: "10001"`, `cap_drop: [ALL]`, `read_only: true` + `tmpfs: /tmp`,
  `security_opt: [no-new-privileges:true]`.
- Swarm : `api` en 2 replicas (`update_config` : `parallelism 1`, `order start-first`, `failure_action rollback`,
  plus `rollback_config`) ; `worker` en 2 replicas (SQS répartit les messages).
