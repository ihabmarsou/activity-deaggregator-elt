# Runbook d'Exploitation & Dictionnaire des Données

Guide opérationnel destiné à l'équipe Data Engineering pour diagnostiquer les incidents, rejouer un pipeline, étendre les sources et consulter les tables BI finales.

---

## 1. Exploitation quotidienne & Relance d'un pipeline

Le DAG Airflow `elt_daily_activity_pipeline` s'exécute du lundi au vendredi à **06h00 UTC** (`max_active_runs=1`).

### Rejouer le pipeline complet en local ou en urgence
```bash
make run-elt
```
Toutes les étapes sont **idempotentes** :
* `elt-ingest extract-load` ignore les fichiers dont le couple `(source_uri, source_etag)` existe déjà dans `raw.ops_ingested_files` et synchronise `raw.calendar` jusqu'au 31/12 de l'année en cours.
* `int_window_observations_deduplicated` et `fct_daily_user_activity` utilisent la stratégie dbt `delete+insert`.
* `elt-solve` ne réécrit que les lignes modifiées sous verrou consultatif PostgreSQL (`pg_advisory_xact_lock`).

### Reprise après échec par étape
| Étape en échec | Symptôme probable | Action de remédiation |
| :--- | :--- | :--- |
| `extract_load_s3_to_raw` | Erreur réseau S3/PostgreSQL ou droits IAM. | Vérifier `AWS_REGION`, `S3_BUCKET_NAME`, `DATABASE_URL`, puis relancer la tâche (aucun doublon possible). |
| `dbt_source_freshness` | Aucun nouveau fichier reçu depuis > 36 h / 72 h. | Vérifier le dépôt des exports CSV côté SaaS/S3 sous `S3_PREFIX`. |
| `dbt_build_staging_and_intermediate` | Échec `assert_silver_loses_no_raw_rows` ou `assert_window_bounds_valid`. | Inspecter `stg_s3__activity_exports` et `intermediate.err_int_activity_exports_rejected`. |
| `run_solver_reconstruction_wap` | `ReconstructionInconsistencyError` (rollback effectué). | Des fenêtres se contredisent (ex. somme 7j > somme 30j incluante). Les tables `marts.*` restent saines : corriger l'export S3 fautif et relancer. |
| `dbt_build_marts` | Échec d'un test `relationships` ou `tag:marts_audit`. | Vérifier que `raw.calendar` est bien synchronisée (`make init-raw`), puis relancer `dbt build --select marts`. |

---

## 2. Diagnostic de la quarantaine (`err_int_activity_exports_rejected`)

Contrairement à une ingestion fragile qui plante sur une ligne mal formée, toute anomalie de format est conservée dans la vue `intermediate.err_int_activity_exports_rejected` avec la raison exacte :

```sql
-- Lister les derniers rejets (fichiers illisibles ou lignes CSV invalides)
SELECT
    file_name,
    line_number,
    rejection_reason,
    raw_line,
    rejected_at
FROM intermediate.err_int_activity_exports_rejected
ORDER BY rejected_at DESC
LIMIT 50;
```

**Raisons possibles :**
* `fichier non décodable en UTF-8 (...)` (`line_number = 0` dans `raw.ops_ingested_files`) : réencoder le fichier source en UTF-8.
* `missing_required_columns` : l'en-tête ne contient pas `user_id` et `prompt_count`.
* `incomplete_row`, `missing_user_id`, `missing_prompt_count`, `negative_prompt_count`, `non_integer_prompt_count`, `duplicate_user_id_in_file`.

**Pour corriger un fichier** : redéposez simplement le fichier corrigé sur S3 sous le même nom. Son nouvel `ETag` déclenchera automatiquement son rechargement et la déduplication dans `int_window_observations_deduplicated` conservera la version la plus récente.

---

## 3. Ajouter une nouvelle source de données pas à pas

1. **Configurer la source** : ajoutez une entrée dans [ingestion/config/sources.yml](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/ingestion/config/sources.yml) (préfixe, pattern, encodage, retries).
2. **Créer la table `raw` d'atterrissage** : ajoutez le DDL brut (colonnes `TEXT` + `_loaded_at`) dans [orchestration/scripts/init_raw_tables.sql](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/orchestration/scripts/init_raw_tables.sql).
3. **Implémenter le connecteur & loader** : créez un module dédié dans `ingestion/src/connectors/` et `ingestion/src/loaders/` (Extract & Load pur, zéro logique métier) + ses tests unitaires dans `ingestion/tests/` avec doublures en mémoire.
4. **Déclarer la source dbt** : ajoutez la table dans [transformation/models/_sources.yml](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/models/_sources.yml) avec `loaded_at_field: _loaded_at` et `freshness`.
5. **Créer les modèles dbt** :
   * `transformation/models/staging/<source>/stg_<source>__<entite>.sql` (vue 1:1, renommage, typage) + `_<source>__models.yml`.
   * Intégrer les jointures/calculs dans `transformation/models/intermediate/`.
   * Exposer les colonnes finales dans `transformation/models/marts/` avec tests `unique`, `not_null`, `relationships`.
6. **Mettre à jour l'orchestration** : ajoutez la tâche correspondante dans [orchestration/dags/elt_daily_activity_dag.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/orchestration/dags/elt_daily_activity_dag.py).

---

## 4. Dictionnaire métier des tables finales (`marts.*`)

### `marts.dim_calendar`
Dimension calendrier dynamique continue (du `2024-01-01` au 31 décembre de l'année courante).

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `calendar_date` | `DATE` | Clé primaire : date calendaire. |
| `day_of_month` | `SMALLINT` | Jour du mois (`1` à `31`). |
| `month_number` | `SMALLINT` | Numéro du mois (`1` à `12`). |
| `year_number` | `SMALLINT` | Année sur 4 chiffres. |
| `season_name` | `TEXT` | Saison astronomique (`Spring`, `Summer`, `Autumn`, `Winter`). |
| `is_working_day` | `BOOLEAN` | `TRUE` du lundi au vendredi hors jours fériés français (`raw.calendar`). |
| `is_public_holiday` | `BOOLEAN` | `TRUE` si la date correspond à un jour férié légal français. |
| `holiday_name` | `TEXT` | Libellé du jour férié (`NULL` sinon). |

### `marts.dim_users`
Référentiel des utilisateurs observés dans les exports valides.

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `user_id` | `TEXT` | Clé primaire de l'utilisateur. |
| `first_seen_date` | `DATE` | Date de début de la plus ancienne fenêtre observée (FK `dim_calendar`). |
| `last_seen_date` | `DATE` | Date de fin de la plus récente fenêtre observée (FK `dim_calendar`). |
| `observation_count` | `INTEGER` | Nombre total de fenêtres distinctes dédoublonnées pour l'utilisateur. |
| `updated_at` | `TIMESTAMPTZ` | Horodatage du dernier chargement brut pris en compte. |

### `marts.fct_daily_user_activity`
Table de faits incrémentale contenant l'activité journalière reconstruite pour chaque utilisateur sur sa plage observée.

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `daily_activity_id` | `TEXT` | Clé primaire substitutive `MD5(user_id \| activity_date)`. |
| `user_id` | `TEXT` | Identifiant utilisateur (FK `dim_users`). |
| `activity_date` | `DATE` | Date d'activité (FK `dim_calendar`). |
| `estimated_activity` | `INTEGER` | Activité journalière entière reconstruite (`>= 0`, strictement `0` si `is_working_day = FALSE`). |
| `continuous_estimate` | `DOUBLE PRECISION` | Solution continue issue de l'étape QP avant arrondi MILP. |
| `is_stable` | `BOOLEAN` | `TRUE` si `activity_date <= max_date - ANCHOR_HORIZON_DAYS` (ancrage souple). |
| `is_working_day` | `BOOLEAN` | Rappel du statut jour ouvré issu de `dim_calendar`. |
| `updated_at` | `TIMESTAMPTZ` | Horodatage de la dernière écriture validée par le solveur WAP. |
