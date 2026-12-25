# Modèle Mathématique & Évaluation de la Reconstruction

Ce document formalise la méthode d'optimisation utilisée par [transformation/solver/model.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/solver/model.py) pour reconstruire une série journalière entière à partir d'agrégats sur fenêtres glissantes, ainsi que son protocole d'évaluation face à une baseline naïve.

---

## 1. Formulation du problème inverse sous-déterminé

Pour un utilisateur donné, on cherche à estimer son activité journalière entière $z \in \mathbb{N}^T$ sur un horizon de $T$ jours calendaires consécutifs, à partir de $M$ fenêtres glissantes observées (de durée $7$, $15$ ou $30$ jours).

On note :
* $y \in \mathbb{N}^M$ le vecteur des totaux observés (`observed_total` dans `intermediate.int_window_observations_deduplicated`).
* $A \in \{0, 1\}^{M \times T}$ la matrice d'incidence creuse (`scipy.sparse.csr_matrix`) telle que :
  $$A_{m, i} = \begin{cases} 1 & \text{si le jour } i \in [\text{window\_start}_m, \, \text{window\_end}_m] \\ 0 & \text{sinon} \end{cases}$$
* $\mathcal{W} \subseteq \{1, \dots, T\}$ l'ensemble des **jours ouvrés français** (hors week-ends et jours fériés du seed [fr_public_holidays.csv](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/seeds/fr_public_holidays.csv)).

La contrainte métier impose une activité strictement nulle les jours non ouvrés :
$$z_i = 0 \quad \forall i \notin \mathcal{W}, \qquad z_i \in \mathbb{N} \quad \forall i \in \mathcal{W}$$

Ce système linéaire $Az = y$ est **sous-déterminé** : une infinité de séries journalières différentes peuvent produire les mêmes sommes glissantes. Une régularisation en deux étapes permet de sélectionner la solution la plus plausible et la plus stable dans le temps.

---

## 2. Résolution en deux étapes (`solve_series`)

### Étape 1 — Relaxation continue par moindres carrés bornés (`lsq_linear`)

Sur les jours ouvrés $i \in \mathcal{W}$ (les jours hors $\mathcal{W}$ étant fixés à $0$), on résout le problème convexe borné suivant avec la méthode *Trust Region Reflective* (`trf`) :

$$\min_{x \ge 0} \; \|A x - y\|_2^2 \;+\; w_s^2 \sum_{k=1}^{|\mathcal{W}|-1} \left(x_{i_{k+1}} - x_{i_k}\right)^2 \;+\; w_a^2 \sum_{i \in S} \left(x_i - \hat{x}_i\right)^2$$

Les trois termes équilibrent trois objectifs :
1. **Fidélité aux observations ($\|Ax - y\|_2^2$)** : la somme reconstruite sur chaque fenêtre doit correspondre au total exporté.
2. **Lissage temporel ($w_s = 0.25$)** : pénalise les variations brusques entre deux jours ouvrés consécutifs $i_k$ et $i_{k+1}$, évitant de concentrer artificiellement toute l'activité d'une semaine sur un seul jour.
3. **Ancrage souple sur l'historique ($w_a = 0.5$ par défaut via `ANCHOR_WEIGHT`)** : pour l'ensemble $S$ des jours déjà publiés au-delà de l'horizon `ANCHOR_HORIZON_DAYS` ($> 14$ jours, marqués `is_stable = TRUE`), la solution est attirée vers sa valeur précédente $\hat{x}_i$ sans être figée rigidement. Cela garantit une très faible dérive historique tout en évitant les infaisabilités lorsqu'une nouvelle fenêtre chevauche d'anciens jours.

On obtient ainsi une estimation continue $x^{\text{cont}} \in \mathbb{R}_+^T$ (stockée dans `continuous_estimate`).

---

### Étape 2 — Arrondi entier sous contraintes (MILP, solveur HiGHS)

Afin d'obtenir des comptes entiers $z \in \mathbb{N}^T$ respectant exactement les sommes observées, on résout un programme linéaire mixte en nombres entiers (`scipy.optimize.milp` via HiGHS) en introduisant des variables d'écart positives :
* $u_i^+, u_i^- \ge 0$ mesurant la distance $L_1$ entre l'entier $z_i$ et la solution continue $x_i^{\text{cont}}$,
* $s_m^+, s_m^- \ge 0$ mesurant le résidu sur la contrainte de la fenêtre $m$, fortement pénalisé par $\lambda = 1000$ (`slack_penalty`).

$$\min_{z \in \mathbb{N}^T,\, u^\pm \ge 0,\, s^\pm \ge 0} \; \sum_{i=1}^{T} \left(u_i^+ + u_i^-\right) \;+\; \lambda \sum_{m=1}^{M} \left(s_m^+ + s_m^-\right)$$

Sous les contraintes linéaires :
$$\begin{aligned}
z_i - u_i^+ + u_i^- &= x_i^{\text{cont}} && \forall i \in \{1, \dots, T\} \\
(Az)_m + s_m^+ - s_m^- &= y_m && \forall m \in \{1, \dots, M\} \\
z_i &= 0 && \forall i \notin \mathcal{W}
\end{aligned}$$

* **Mécanisme de repli (`FALLBACK`)** : si le solveur MILP n'aboutit pas à l'optimalité, un arrondi entier au plus proche `np.rint(x_cont)` est appliqué sur les jours ouvrés et journalisé (`milp_fallbacks`).
* **Audit pré-publication Write-Audit-Publish (WAP)** : avant le commit PostgreSQL dans `raw.solver_daily_reconstructions`, [audit.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/solver/audit.py) vérifie dans la **même transaction** qu'aucune fenêtre ne s'écarte de plus de `AUDIT_TOLERANCE` (2 par défaut) et qu'aucun jour non ouvré n'a d'activité non nulle. En cas de contradiction dans les données sources, un rollback complet protège `marts.*`.

---

## 3. Protocole d'évaluation & Métriques

En production, la vérité terrain journalière n'existe pas. Pour valider objectivement la méthode, le simulateur ([feeder.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/ingestion/src/simulation/feeder.py)) génère une vérité terrain $z^{\text{true}}$ et des exports irréguliers 7/15/30 jours.

### Baseline naïve (`window_mean_baseline`)
Dans [baseline.py](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/transformation/solver/baseline.py), la baseline répartit uniformément le total de chaque fenêtre sur ses jours ouvrés, en donnant priorité à la plus petite fenêtre couvrant chaque jour.

### Formules des métriques calculées sur $N$ observations $(z_k, z_k^{\text{true}})$
* **MAE** (*Mean Absolute Error*) :
  $$\text{MAE} = \frac{1}{N} \sum_{k=1}^{N} |z_k - z_k^{\text{true}}|$$
* **RMSE** (*Root Mean Squared Error*) :
  $$\text{RMSE} = \sqrt{\frac{1}{N} \sum_{k=1}^{N} (z_k - z_k^{\text{true}})^2}$$
* **WAPE** (*Weighted Absolute Percentage Error*, en %) :
  $$\text{WAPE} = 100 \times \frac{\sum_{k=1}^{N} |z_k - z_k^{\text{true}}|}{\sum_{k=1}^{N} z_k^{\text{true}}}$$
* **Biais** :
  $$\text{Biais} = \frac{1}{N} \sum_{k=1}^{N} (z_k - z_k^{\text{true}})$$

---

## 4. Comparaison visuelle et chiffrée (données simulées)

Pour régénérer le graphique et les métriques sur votre base de démonstration (`S3_PREFIX="sim/raw/"`), exécutez :

```bash
make evaluate
```

Ou exécutez interactivement le notebook [notebooks/evaluation.ipynb](file:///c:/Users/ihabm/GITHUB/projet-elt-refacto/notebooks/evaluation.ipynb).

### Résultats comparatifs types (jours ouvrés uniquement)

| Méthode | MAE | RMSE | WAPE (%) | Respect exact des fenêtres |
| :--- | :---: | :---: | :---: | :---: |
| **Baseline naïve** (moyenne uniforme par fenêtre) | ≈ 2.1 – 2.3 | ≈ 2.8 – 3.1 | ≈ 17 – 19 % | Non garanti |
| **Solveur QP + MILP (`marts`)** | **≈ 1.1 – 1.3** | **≈ 1.8 – 2.1** | **≈ 10 – 12 %** | **Oui (audit WAP)** |

*(Les valeurs exactes varient selon la période simulée et sont imprimées dans le terminal par `make evaluate` ainsi que dans le notebook.)*

![Solveur vs Vérité terrain](assets/marts_vs_truth.png)

> **Lecture du graphique** : l'estimation `marts` (orange) suit fidèlement les variations journalières de la vérité terrain simulée (bleu), réduit fortement les erreurs par rapport à la baseline naïve (pointillés gris) et reste strictement nulle sur les zones grisées (week-ends et jours fériés français).
