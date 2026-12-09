# 📝 Rendu de l'équipe

> Chaque section est rédigée par le(s) titulaire(s) du rôle, **dans une PR relue par un autre
> membre**. Réponses courtes et précises : 3 à 6 lignes, avec une commande ou un extrait de
> code quand c'est utile. Le post-mortem est rédigé ensemble.

**Équipe** : … · **Dépôt** : … · **Release** : `v1.0.0`

---

## 1. Rôle API — @…

**Q1.** Pourquoi `POST /upload` renvoie-t-il `202 Accepted` et pas `200 OK` ? Que doit faire le client ensuite ?

> …

**Q2.** Dans quel ordre l'API écrit-elle dans S3, DynamoDB et SQS ? Que se passerait-il si on envoyait le message SQS **avant** d'écrire `PENDING` ?

> …

**Q3.** Comment l'API obtient-elle ses identifiants AWS en compose, puis en Swarm ? Pourquoi garder un « repli » sur les variables d'environnement ?

> …

**Q4.** Comparez `docker history` de votre image avant / après le multi-stage. Qu'est-ce qui a disparu de l'image finale, et pourquoi la taille ne baisse-t-elle pas autant qu'espéré ?

> …

## 2. Rôle Worker — @…

**Q1.** Que se passe-t-il si le worker plante **entre** `receive_message` et `delete_message` ? Le fichier est-il perdu ? Peut-il être traité deux fois ?

> …

**Q2.** Quelle différence faites-vous entre une erreur « définitive » (→ `FAILED`) et une erreur « passagère » (→ retry puis DLQ) ? Donnez un exemple de chaque.

> …

**Q3.** Pourquoi un long polling (`WaitTimeSeconds=10`) plutôt qu'une boucle `receive_message` + `sleep(1)` ?

> …

**Q4.** Avec 2 replicas du worker en Swarm, comment SQS évite-t-il qu'un même message soit traité par les deux en même temps ? Montrez-le avec une requête PromQL.

> …

## 3. Rôle Plateforme — @Awakzyy

**Q1.** Pourquoi le worker n'est-il **pas** sur le réseau `front` ? Quel risque concret cela évite-t-il ?

> Le worker ne parle qu'à Floci (S3, SQS, DynamoDB) et n'a aucune raison d'être joignable depuis l'extérieur : il n'est que sur `back`, comme Floci. Seuls `api` (clients + Floci) et `prometheus` (scrape + Grafana) sont sur les deux réseaux.
> Risque évité : si un service exposé sur `front` est compromis (Grafana en `admin/admin`, Portainer), il ne peut joindre ni le worker (son `/metrics` sur 9100 n'est pas authentifié, et le worker détient les identifiants AWS), ni Floci, qui contient les fichiers et les résultats. La surface d'attaque se limite à l'API.
> Vérification : check « En marche : api attachée à front, worker non » ✅ (`docker inspect pipeline-worker-1 --format '{{json .NetworkSettings.Networks}}'` → `pipeline_back` uniquement).

**Q2.** Named volume ou bind mount : lequel avez-vous utilisé pour quoi, et pourquoi ?

> **Named volumes** pour les données à conserver : `floci-data` (avec `FLOCI_STORAGE_MODE=persistent`), `prometheus-data`, `grafana-data`. Gérés par Docker, indépendants du chemin sur l'hôte, ils survivent à un redémarrage : après `docker compose restart floci`, `docker compose run --rm init` affiche « déjà présent » partout.
> **Bind mounts en lecture seule** pour la configuration versionnée dans le dépôt : `./infra/init:/init:ro`, `prometheus.yml`, provisioning et dashboard Grafana. Modifier le fichier dans Git suffit, sans rebuild d'image.
> En Swarm, ces bind mounts deviennent des `configs:` (`init_script`, `prometheus_config`…) : un autre nœud n'aurait pas les fichiers du dépôt sur son disque.

**Q3.** Pourquoi `docker stack deploy` a-t-il besoin d'une registry, alors que `docker compose` non ?

> `docker compose` construit l'image (`build:`) et la lance sur **le même** démon Docker : l'image est déjà présente localement.
> En Swarm, `build:` est ignoré : le manager crée des tâches que chaque nœud exécute en **tirant l'image par son nom** (et son digest). Il faut donc une registry accessible par les nœuds, même avec un seul nœud.
> D'où `scripts/swarm-up.sh` : registry locale `registry:3.1.2` sur `127.0.0.1:5000`, `docker compose build` + `docker compose push api worker`, puis `docker stack deploy --with-registry-auth`. Même chose pour le rolling update : `TAG=1.1.0 docker compose push api` avant `docker service update`.

**Q4.** Les Docker secrets n'existent qu'en mode Swarm. Où se trouve le secret dans le conteneur, et en quoi est-ce mieux qu'une variable d'environnement ?

> Il est monté comme fichier, en mémoire (tmpfs) et en lecture seule, dans `/run/secrets/<nom>`, uniquement pour les services qui le déclarent (`init`, `api`, `worker`) :
> `docker exec $(docker ps -qf name=pipeline_api | head -1) ls -l /run/secrets` → `-r--r--r-- 1 root root 4 … aws_access_key_id` et `aws_secret_access_key`.
> Une variable d'environnement est visible dans `docker inspect`, dans `/proc/<pid>/environ`, héritée par les processus enfants, et finit souvent dans les logs ou dans le fichier compose versionné. Le secret est chiffré dans le Raft du Swarm, transmis en TLS aux seuls nœuds concernés, et absent de l'image, de `stack.yml` et de `docker inspect`.

## 4. Rôle CI & Ops — @…

**Q1.** Pourquoi scanner l'image **avant** de la pousser sur GHCR, et pas après ?

> …

**Q2.** Pourquoi la protection de `main` exige-t-elle le job `ci-ok` plutôt que directement `e2e` ? (Indice : que vaut un job *sauté* pour GitHub ?)

> …

**Q3.** Pourquoi Prometheus utilise-t-il `tasks.api` en Swarm et pas `api` ?

> …

**Q4.** Collez une capture (ou la requête PromQL) du panel Grafana le plus utile pendant `./scripts/load.sh`, et expliquez ce qu'il montre.

> …

## 5. Questions d'équipe

**E1.** Décrivez le rolling update de l'API (version affichée par `/healthz` avant/après) et le rollback sur l'image cassée : commandes, durée, y a-t-il eu une coupure ?

> …

**E2.** Quelle modification du contrat (`docs/CONTRAT.md`) avez-vous dû négocier entre rôles ? Lien vers l'issue ou la PR.

> …

**E3.** Quelle review vous a fait trouver un vrai problème ? Lien vers le commentaire.

> …

**E4.** Si vous deviez passer de 1 à 3 nœuds Swarm, que faudrait-il changer (registry, volumes, Floci…) ?

> …

## 6. Post-mortem d'incident (séquence 4)

| | |
|---|---|
| Issue | #… |
| PR de correction | #… |
| Détecté à / résolu à | … / … |

**Résumé** (2 lignes, compréhensible par un non-technicien) :

> …

**Chronologie** :

| Heure | Événement |
|---|---|
| | |

**Cause racine** (les « 5 pourquoi ») :

> …

**Ce qui a bien marché / ce qui a mal marché** :

> …

**Actions pour que ça ne se reproduise pas** (avec un responsable chacune) :

- [ ] …
