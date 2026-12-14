-- Étape 3 — Analyse (Spark SQL). La vue `tournages` pointe sur processed/tournages_clean.
-- Chaque requête est séparée par une ligne « -- name: <nom_du_dataset> » ; son résultat
-- est écrit dans curated/<nom_du_dataset>/ (Parquet) et curated/<nom_du_dataset>.csv.

-- name: tournages_par_arrondissement_annee
-- Dataset final n°1 : volume de tournages par arrondissement et par année.
SELECT
    arrondissement,
    annee,
    COUNT(*)                                                     AS nb_lieux,
    COUNT(DISTINCT titre_norm)                                   AS nb_productions,
    SUM(CASE WHEN type_norm = 'Long métrage' THEN 1 ELSE 0 END)  AS nb_long_metrage,
    SUM(CASE WHEN type_norm IN ('Série TV', 'Série Web') THEN 1 ELSE 0 END) AS nb_series,
    SUM(CASE WHEN type_norm = 'Téléfilm' THEN 1 ELSE 0 END)      AS nb_telefilms,
    ROUND(100.0 * SUM(CASE WHEN type_norm IN ('Série TV', 'Série Web') THEN 1 ELSE 0 END)
          / COUNT(*), 1)                                         AS part_series_pct
FROM tournages
WHERE arrondissement IS NOT NULL
GROUP BY arrondissement, annee
ORDER BY arrondissement, annee;

-- name: classement_avant_apres_covid
-- Dataset final n°2 (réponse à la question) : moyenne annuelle de lieux de tournage
-- par arrondissement avant (2016-2019) et après (2021 et +) le Covid ; 2020 est exclue.
WITH par_an AS (
    SELECT arrondissement, annee, COUNT(*) AS nb_lieux,
           SUM(CASE WHEN type_norm IN ('Série TV', 'Série Web') THEN 1 ELSE 0 END) AS nb_series
    FROM tournages
    WHERE arrondissement IS NOT NULL
    GROUP BY arrondissement, annee
),
periodes AS (
    SELECT arrondissement,
           CASE WHEN annee BETWEEN 2016 AND 2019 THEN 'avant' WHEN annee >= 2021 THEN 'apres' END AS periode,
           nb_lieux, nb_series
    FROM par_an
),
agg AS (
    SELECT arrondissement,
           SUM(CASE WHEN periode = 'avant' THEN nb_lieux END) / 4.0                          AS moy_an_avant,
           -- divisé par le nombre d'années publiées depuis 2021 (identique pour tous les arrondissements)
           SUM(CASE WHEN periode = 'apres' THEN nb_lieux END)
             / (SELECT COUNT(DISTINCT annee) FROM tournages WHERE annee >= 2021)              AS moy_an_apres,
           100.0 * SUM(CASE WHEN periode = 'avant' THEN nb_series END)
             / NULLIF(SUM(CASE WHEN periode = 'avant' THEN nb_lieux END), 0)                 AS part_series_avant_pct,
           100.0 * SUM(CASE WHEN periode = 'apres' THEN nb_series END)
             / NULLIF(SUM(CASE WHEN periode = 'apres' THEN nb_lieux END), 0)                 AS part_series_apres_pct,
           SUM(nb_lieux)                                                                     AS total_lieux
    FROM periodes
    WHERE periode IS NOT NULL
    GROUP BY arrondissement
)
SELECT arrondissement,
       total_lieux,
       ROUND(moy_an_avant, 1)                                          AS moy_an_avant,
       ROUND(moy_an_apres, 1)                                          AS moy_an_apres,
       ROUND(100.0 * (moy_an_apres - moy_an_avant) / moy_an_avant, 1)  AS evolution_pct,
       ROUND(part_series_avant_pct, 1)                                 AS part_series_avant_pct,
       ROUND(part_series_apres_pct, 1)                                 AS part_series_apres_pct,
       RANK() OVER (ORDER BY total_lieux DESC)                         AS rang
FROM agg
ORDER BY rang;

-- name: synthese_paris
-- Vue d'ensemble Paris entier, par année et type (sert aux graphiques du rapport).
SELECT annee, type_norm, COUNT(*) AS nb_lieux, COUNT(DISTINCT titre_norm) AS nb_productions
FROM tournages
GROUP BY annee, type_norm
ORDER BY annee, type_norm;
