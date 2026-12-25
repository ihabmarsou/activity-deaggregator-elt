# Conventions de nommage & Standards de code

Ce guide fixe les règles appliquées sur l'ensemble du monorepo afin d'assurer lisibilité, cohérence et maintenabilité.

---

## 1. Conventions de nommage dbt & SQL

### Modèles par couche
* **Staging** : `stg_<source>__<entite_pluriel>.sql` (double underscore entre source et entité).
  Exemples : `stg_s3__activity_exports.sql`, `stg_calendar__days.sql`, `ops_stg_s3__ingested_files.sql` (préfixe `ops_` pour le suivi technique d'ingestion).
* **Intermediate** : `int_<entite>_<verbe_ou_statut>.sql`.
  Exemples : `int_window_observations_deduplicated.sql`, `int_calendar_days.sql`, `err_int_activity_exports_rejected.sql` (préfixe `err_` pour les tables/vues d'erreurs et de quarantaine).
* **Marts** :
  * Tables de faits : `fct_<evenement_pluriel_ou_grain>.sql` (ex. `fct_daily_user_activity.sql`).
  * Dimensions : `dim_<entite_pluriel>.sql` (ex. `dim_calendar.sql`, `dim_users.sql`).
* **Tests singuliers** : `assert_<regle_metier>.sql` dans `transformation/tests/`.

### Colonnes (strictement `snake_case` en anglais)
* **Clés primaires / étrangères** : `<entite_singulier>_id` (ex. `user_id`, `observation_id`, `daily_activity_id`).
* **Dates (UTC / calendrier)** : `<evenement>_date` (ex. `activity_date`, `window_start`, `window_end`, `first_seen_date`).
* **Timestamps** : `<evenement>_at` (ex. `updated_at`, `rejected_at`) ; métadonnées techniques d'ingestion préfixées par `_` (`_loaded_at`, `_source_uri`, `_source_etag`).
* **Colonnes brutes non nettoyées** : suffixe `_raw` dans `raw` (ex. `user_id_raw`, `prompt_count_raw`).
* **Booléens** : préfixe `is_` ou `has_` (ex. `is_working_day`, `is_stable`, `is_valid_row`, `has_required_columns`).
* **Métriques / compteurs** : explicites (`estimated_activity`, `observed_total`, `observation_count`).

---

## 2. Standards de code Python (`Ruff`)

* Version cible : **Python 3.12**, longueur de ligne maximale : **100 caractères**.
* Règles Ruff actives dans [pyproject.toml](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/pyproject.toml) : `E`, `F`, `I` (tri des imports), `UP` (syntaxe moderne), `B` (bugbear), `SIM` (simplifications).
* **Séparation pureté / I/O** :
  * Les fonctions métier pures (`extract_csv_rows`, `solve_series`, `window_mean_baseline`) ne font aucun appel S3 ou SQL.
  * Toute lecture d'environnement passe exclusivement par [ingestion/src/utils/config.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/ingestion/src/utils/config.py) (contrôlé automatiquement par `test_only_config_reads_environment`).
  * Le module [ingestion/src/simulation/feeder.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/ingestion/src/simulation/feeder.py) n'est jamais importé par les connecteurs, loaders ou le solveur (contrôlé par `test_production_ingestion_never_imports_simulation`).

---

## 3. Standards SQL / dbt (`SQLFluff`)

* Dialecte `postgres`, templeur `dbt`, indentation à **4 espaces**.
* Mots-clés SQL en **MAJUSCULES** (`SELECT`, `FROM`, `WHERE`, `COALESCE`, `INNER JOIN`).
* Privilégier les **CTE nommées** (`WITH ... AS (...)`) plutôt que les sous-requêtes imbriquées.
* Toujours qualifier les colonnes lors de jointures (`f.activity_date`, `c.calendar_date`) et utiliser `AS` pour les alias de tables et de colonnes.
* Ne jamais référencer directement un nom de table physique : utiliser systématiquement `{{ source(...) }}` (sur `raw.*` en `staging`, et sur `solver.daily_reconstructions` dans `fct_daily_user_activity`) et `{{ ref(...) }}` entre modèles dbt.

---

## 4. Workflow Git & Checklist de revue de PR

### Convention de nommage des branches
* `feat/<sujet-court>` : nouvelle source, nouveau modèle dbt ou nouvelle fonctionnalité.
* `fix/<sujet-court>` : correction de bug ou d'anomalie de données.
* `refactor/<sujet-court>` : refactoring sans changement de comportement métier.
* `docs/<sujet-court>` : mise à jour de documentation.
* `chore/<sujet-court>` : outillage, dépendances, CI/CD.

### Checklist avant d'ouvrir une Pull Request
1. [ ] `make lint` (`ruff` + `sqlfluff`) passe sans erreur.
2. [ ] `make test-python` passe sans appel réseau ni base externe.
3. [ ] `make dbt-dev` construit les modèles modifiés et exécute tous les tests sur schéma personnel.
4. [ ] Tout nouveau modèle dbt possède sa description et ses tests (`not_null`, `unique`, `relationships`, `accepted_values`) dans le fichier `_models.yml` correspondant.
5. [ ] Aucun secret, `.env` ou `profiles.yml` n'est suivi par Git.
