# Guide de démonstration

Durée : 9 minutes, pour une personne qui parle et manipule à la fois. Écran partagé en deux : le navigateur à gauche, un terminal à droite.

Les deux commandes de la démonstration mettent de dix à vingt-cinq secondes à répondre. Lancer d'abord, parler ensuite : la phrase à dire couvre l'attente.

## Avant d'entrer dans la salle

Compter 10 minutes si les données existent déjà, 15 si elles ont plus de 12 heures.

```bash
cd sentinel-lake
make demo          # démarre tout, puis affiche l'état
make batch         # environ 4 minutes : ramène la frontière dans la dernière heure affichée
```

Si l'historique a plus de 12 heures, tout régénérer, sinon un trou apparaît dans les courbes. La séquence a pris moins de dix minutes (`evidence/depuis_zero.txt`) :

```bash
make clean && make up && make seed && make batch && make stream
```

Vérifier avant de commencer :

- aucune attaque ni `make test` dans l'heure qui précède : la vue Direct montre la dernière heure, et la démonstration doit s'ouvrir sur une situation calme
- `make status` : tous les services sont `healthy` ou `Up`, et `covered_until` affiche une date
- <http://localhost:18000> affiche une courbe coupée par une ligne verticale marquée Frontière, et la mention Direct apparaît à côté de l'heure
- fermer les autres applications : la plateforme complète occupe 14,5 Go de mémoire, et davantage pendant un batch
- garder prêtes à coller, sans les lancer, les deux commandes : `make attack SCENARIO=credential_stuffing DUREE=60` et `make voyage`
- ouvrir `Demo.mp4` dans un onglet, au cas où

## Déroulé

### 0:00 à 1:30. La situation normale

**Faire.** Ouvrir <http://localhost:18000>, cliquer sur l'écran de l'ordinateur pour entrer, faire défiler la page d'accueil (30 secondes), puis cliquer sur Tableau de bord.

**Attendu.** La courbe suit la bande beige. Une ligne verticale sépare la partie batch de la partie speed.

**Dire.** Voici ChimouPay en ce moment. La bande, c'est la normale : ce que ce service fait d'habitude un jour comme celui-ci, à cette heure. Elle vient de soixante jours d'historique calculés par le batch. La courbe, c'est le présent, calculé par le streaming. La ligne verticale est la frontière : à gauche on croit le batch, à droite le speed.

**Secours.** Si la page est vide : `docker compose restart api`, puis attendre dix secondes. Si le flux est annoncé interrompu : `docker compose restart stream-speed`, puis une minute.

### 1:30 à 3:30. L'attaque

**Faire.** Dans le terminal :

```bash
make attack SCENARIO=credential_stuffing DUREE=60
```

**Attendu.** Au bout d'une dizaine de secondes, une alerte critique apparaît dans la vue Direct. La courbe sort de la bande à la minute suivante.

**Dire, en attendant l'alerte.** Des identifiants volés ailleurs sont essayés ici, depuis des dizaines d'adresses. Prise une à une, aucune adresse n'est suspecte. C'est l'ensemble, comparé à la normale du service d'authentification, qui déclenche. Ce ne sont que des lignes de journal : rien n'est attaqué.

**Secours.** Pas d'alerte après 20 secondes : lancer `make attack SCENARIO=scan_ports DUREE=30`, dont la règle ne dépend que d'un seuil fixe.

### 3:30 à 5:00. L'explication

**Faire.** Onglet **Alertes**. Montrer la première ligne et sa phrase d'explication. Filtrer par technique.

**Attendu.** Le nombre de comptes en échec, le seuil, la normale du créneau et l'écart en σ.

**Dire.** Une alerte qui n'explique rien oblige à refaire l'enquête. Celle-ci donne ce qui a été vu, ce qui était attendu et la règle qui a déclenché. Et vingt minutes d'attaque font un incident, pas vingt lignes.

**Secours.** Si la liste est vide, effacer les filtres, puis élargir la période à 7 jours.

### 5:00 à 6:30. Le retour à l'historique

**Faire.** Onglet **Historique**. Montrer la carte de chaleur, puis le classement des sources.

**Attendu.** Le rythme de la semaine est visible ; les sources les plus risquées sont classées.

**Dire.** Ici presque tout vient du batch ; seule la toute fin de la courbe, après la frontière, vient du speed. Cette carte, c'est la normale elle-même : la nuit, le week-end, les pointes. Et ce classement répond à une autre question que le direct : qui concentre le risque depuis un mois ? Certaines attaques n'apparaissent que là, comme l'attaque lente, invisible à la minute.

**Secours.** Montrer la figure correspondante du rapport.

### 6:30 à 8:00. Le voyage dans le temps

**Faire.**

```bash
make voyage
```

**Attendu.** En 20 à 25 secondes, quatre blocs : la table saine, la même après une mise à jour sans filtre (tout est devenu **faible**), la version précédente encore lisible, la table réparée.

**Dire, pendant l'exécution.** Quelqu'un lance une mise à jour sans filtre et efface la gravité de toutes les attaques. Avec de simples fichiers, il faudrait une sauvegarde. Iceberg garde les versions : on relit celle d'avant, puis on y revient en une commande.

**Secours.** Ouvrir `evidence/iceberg/demonstration.txt`, section 4.

### 8:00 à 9:00. La machinerie

**Faire.** Onglet **Plateforme**.

**Attendu.** Aucun message en attente, délai p95 de quelques secondes pour la détection, tous les jobs actifs, date de `covered_until`, contrôles de qualité au vert.

**Dire.** Un outil de surveillance doit savoir dire quand il ne surveille plus. Ici : le délai du flux, l'âge du dernier batch, et les contrôles de qualité. Si un contrôle critique échoue, le batch s'arrête et l'ancienne vue reste servie.

**Secours.** `make status` donne la même information dans le terminal.

## S'il reste du temps

```bash
docker kill sl-kafka-2      # un courtier sur trois tombe, le direct continue
docker start sl-kafka-2
```

Les mesures de cette panne sont dans `evidence/resilience/arret_broker.json`.

## Si rien ne démarre

Lancer `Demo.mp4`, un enregistrement réel de ce même déroulé, et le commenter avec les phrases ci-dessus.

## Après

```bash
make down        # arrête en gardant les données
```
