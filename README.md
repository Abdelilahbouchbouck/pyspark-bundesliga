# ⚽ Analyse de la Bundesliga — Pipeline PySpark

Un projet complet d'analyse et d'ingénierie de données de bout en bout construit avec **PySpark**, couvrant l'ingestion de données, la transformation, l'agrégation, le classement via des fonctions de fenêtrage (*Window Functions*), l'export au format Parquet, la visualisation Python et la création d'un tableau de bord Power BI.

> **Contexte :** Simplon Maghreb × Jobintech — Programme de formation Data Analyst (Janvier–Juin 2026)  
> **Durée :** 5 jours (18/05/2026 → 22/05/2026)  
> **Mode :** Projet individuel

![Tableau de bord Power BI](visuals/powerbi_dashboard.png)

---

## 📁 Structure du Répertoire
```
bundesliga-pyspark/
│
├── data/
│   └── ensemble-de-donnees.csv          # Jeu de données brut des matchs de football
│
├── visuals/
│   ├── win_percentage_champions.png
│   ├── goals_scored_champions.png
│   ├── goal_differentials_champions.png
│   └── powerbi_dashboard.png            # Capture d'écran du tableau de bord Power BI
│
├── bundesliga_dashboard.pbix            # Fichier du tableau de bord Power BI
│
└── README.md
```

---

## 🧰 Stack Technique

| Couche | Outils |
|---|---|
| Traitement | PySpark (Google Colab + Databricks) |
| Stockage | Parquet (partitionné) |
| Visualisation | Matplotlib / Pandas `.plot()` |
| Tableau de bord | Power BI Desktop |
| Gestion des versions | Git / GitHub |


---

## 🔄 Aperçu du Pipeline

### 1. Chargement & Préparation
- Lecture du fichier CSV brut dans un DataFrame PySpark avec `inferSchema=True`.
- Renommage des colonnes clés : `FTHG → HomeTeamGoals`, `FTAG → AwayTeamGoals`, `FTR → FinalResult`.

### 2. Ingénierie des Fonctionnalités (*Feature Engineering*)
- Création de colonnes d'indicateurs binaires : `HomeTeamWin`, `AwayTeamWin`, `GameTie` à l'aide de `func.when()`.

### 3. Filtrage
- Conservation exclusive de la **Bundesliga** (`Div == "D1"`).
- Restriction des données aux **saisons 2000–2015**.

### 4. Agrégations
- `df_home_matches` — regroupé par `HomeTeam` + `Season` : victoires à domicile, défaites, matchs nuls, buts marqués/encaissés.
- `df_away_matches` — regroupé par `AwayTeam` + `Season` : victoires à l'extérieur, défaites, matchs nuls, buts marqués/encaissés.

### 5. Jointure
- Renommage des colonnes d'équipes en `Team`, puis jointure interne (*inner join*) des deux DataFrames sur `['Team', 'Season']`.

### 6. Métriques Dérivées

| Colonne | Formule |
|---|---|
| `GoalsScored` | `HomeScoredGoals + AwayScoredGoals` |
| `GoalsAgainst` | `HomeAgainstGoals + AwayAgainstGoals` |
| `Win / Loss / Tie` | Somme des résultats à domicile + à l'extérieur |
| `TotalGames` | `Win + Loss + Tie` |
| `GoalDifferentials` | `GoalsScored - GoalsAgainst` |
| `WinPercentage` | `Win / TotalGames` (arrondi à 3 décimales) |
| `GoalsPerGame` | `GoalsScored / TotalGames` (arrondi à 3 décimales) |
| `GoalsAgainstPerGame` | `GoalsAgainst / TotalGames` (arrondi à 3 décimales) |


### 7. Classement par Fenêtrage (*Window Ranking*)
- Fenêtre partitionnée par `Season`, triée par `GoalDifferentials DESC` puis `WinPercentage DESC`.
- Attribution de la position de l'équipe (`TeamPosition`) avec `row_number()`.

### 8. Exportation
- `football_stats_partitioned` — toutes les équipes, `.partitionBy("Season")`, au format Parquet.
- `football_top_teams` — uniquement les équipes avec `TeamPosition == 1`, au format Parquet.

### 9. Visualisations (Matplotlib via Pandas)
Trois diagrammes à barres sont générés à partir de `df_parque_top` (champions uniquement) :
- **Pourcentage de victoires** par saison (les étiquettes des équipes sont annotées sur les barres).
- **Buts marqués** par saison.
- **Différence de buts** par saison.

### 10. Tableau de bord Power BI
Chargement des deux fichiers Parquet dans Power BI Desktop avec les visuels suivants :
- Graphique à bulles/nuage de points : % Victoires à domicile vs % Victoires à l'extérieur (et sa variante avec la différence de buts).
- Barre empilée : Proportions de victoires / défaites / matchs nuls.
- Tableau : Classement `TeamPosition` par saison.
- Multiples petits graphiques (*Small multiples*) : Tendance de `TeamPosition` par équipe au fil des saisons.
- Cartes KPI : Total des matchs, Total des buts, % moyen de victoires, Moyenne de buts marqués par match, Moyenne de buts encaissés par match.
- Segment de plage de saisons + Filtre d'équipe.

---

## 📊 Mesures DAX (Power BI)

```dax
Average Goals Against Per Game = AVERAGE(football_stats_partitioned[GoalsAgainstPerGame])
Average Goals Per Game         = AVERAGE(football_stats_partitioned[GoalsPerGame])
Average Win%                   = AVERAGE(football_stats_partitioned[WinPercentage])

Away Win% = DIVIDE(
    SUM(football_stats_partitioned[TotalAwayWin]),
    SUM(football_stats_partitioned[TotalAwayWin])
    + SUM(football_stats_partitioned[TotalAwayLoss])
    + SUM(football_stats_partitioned[TotalAwayTie])
)

AwayGoalDiff = SUM(football_stats_partitioned[AwayScoredGoals])
             - SUM(football_stats_partitioned[AwayAgainstGoals])

Home Win% = DIVIDE(
    SUM(football_stats_partitioned[TotalHomeWin]),
    SUM(football_stats_partitioned[TotalHomeWin])
    + SUM(football_stats_partitioned[TotalHomeTie])
    + SUM(football_stats_partitioned[TotalHomeLoss])
)

HomeGoalDiff = SUM(football_stats_partitioned[HomeScoredGoals])
             - SUM(football_stats_partitioned[HomeAgainstGoals])

Total Games  = DIVIDE(SUM(football_stats_partitioned[TotalGames]), 2)
Total Goals  = SUM(football_stats_partitioned[GoalsScored])
```

Remarque sur le Total des Matchs (Total Games) : Chaque match est compté deux fois (une fois pour l'équipe à domicile et une fois pour l'équipe à l'extérieur). La somme brute est donc divisée par 2 pour obtenir le nombre réel de matchs joués.

## 🚀 Comment exécuter le projet (Google Colab)
* Ouvrez le notebook Colab.
* Montez votre Google Drive lorsque vous y êtes invité.
* Importez le fichier ensemble-de-donnees.csv depuis le dossier data/ vers MyDrive/Colab Notebooks/data/.
* Exécutez toutes les cellules — les fichiers Parquet générés seront automatiquement écrits sur votre Drive.

```
# Installer PySpark si nécessaire
!pip install pyspark

# La SparkSession est créée directement à l'intérieur du notebook
spark = SparkSession.builder.getOrCreate()
```

## 🏆 Bonus — Databricks

Principales différences par rapport à Colab :

| | Google Colab | Databricks |
|---|---|---|
| **SparkSession** | Créée manuellement | Disponible sous le nom `spark` (intégré) |
| **Montage Drive** | `google.colab.drive` | Volumes (`/Volumes/...`) |
| **Affichage** | `display()` / matplotlib | `display()` natif avec graphiques intégrés |
| **Exécution** | Cellules séquentielles | Commandes de notebook (`# COMMAND ----------`) |



## ❓ Questions Techniques Clés
Pourquoi utiliser le format Parquet et un partitionnement par saison ? Parquet est un format de stockage colonne qui permet un filtrage et des agrégations très efficaces en ne lisant que les colonnes nécessaires. Le partitionnement par Season (saison) permet à Power BI ou à tout autre outil en aval de charger uniquement le dossier de la saison concernée au lieu de parcourir l'intégralité du jeu de données.

Pourquoi utiliser la différence de buts en premier pour le classement, puis le pourcentage de victoires ? La différence de buts reflète non seulement si une équipe gagne, mais aussi avec quelle ampleur — c'est un indicateur plus fort de domination. L'utiliser comme clé de tri principale, avec le pourcentage de victoires comme critère de départage, reproduit fidèlement la manière dont les vraies ligues de football déterminent leurs champions.

Comment les colonnes HomeTeamWin / AwayTeamWin / GameTie sont-elles dérivées ? La colonne brute FTR contient les valeurs H (victoire à domicile), A (victoire à l'extérieur) ou D (match nul). Chacune est encodée sous forme de colonne d'entiers binaires (0 ou 1) en utilisant func.when(...).otherwise(0), ce qui permet de les sommer directement lors des agrégations groupBy.

## 👤 Auteur
Abdelilah Bouchbouck Junior Data Analyst — Simplon Maghreb × Promotion Jobintech 2026

[GitHub](https://github.com/Abdelilahbouchbouck) · [LinkedIn](https://www.linkedin.com/in/abdelilah-bouchbouk-1b0524225/)