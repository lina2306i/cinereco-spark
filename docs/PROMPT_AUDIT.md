# Prompt d'audit pour Cursor ou Antigravity

Avant : ajouter dans `docs/` le PDF complet du cahier des charges du professeur, si vous l'avez.
Copier le bloc ci-dessous dans le mode agent.

```text
RÔLE
Tu es un examinateur Spark exigeant et indépendant. Le code de ce dépôt a été écrit par un
autre assistant IA et n'a pas été validé sur cette machine. Ne le présume pas correct.

SOURCES, par priorité
1. Le cahier des charges officiel du professeur (PDF dans docs/ s'il existe).
2. docs/cahier_des_charges.md : la partie « PROJET CAPSTONE SPARK » prime sur la feuille de
   route placée avant. Ce texte semble partiel (pages manquantes sur 19) : signale-le.
3. AGENTS.md et docs/cinereco_agent_prompt_guide.md : aides, pas des exigences.

PHASE 1 : audit en lecture seule, sans rien modifier
- Extrais chaque exigence (compétences, noyau minimal, étapes, démo, livrables, critères de réussite).
- Forme ton propre avis avant de lire la section « Écarts connus » du guide de test.
- Écris docs/AUDIT.md avec le tableau :
  exigence | source | statut | preuve (fichier:ligne ou sortie) | correction proposée | priorité
- Statuts : VÉRIFIÉ (exécuté ici), CODÉ NON EXÉCUTÉ, PARTIEL, ABSENT.
- Cherche aussi : fuite temporelle, comparaisons sur des lignes différentes, critères choisis
  sur le test, collect() massifs, chemins en dur, tests qui passeraient même si le code était faux.

PHASE 2 : tests
- Suis docs/GUIDE_TEST_MANUEL.md étapes 0 à 4 sur latest-small.
- Demande mon accord avant toute commande qui supprime des données, des volumes ou des checkpoints.
- À chaque erreur : montre la sortie, donne la cause, propose la correction et attends mon accord.
- Mets à jour les statuts de docs/AUDIT.md avec les sorties réelles.

PHASE 3 : bilan
- Résume : ce qui est conforme, ce qui échoue, ce qui manque, dans l'ordre de priorité pour la note.
- Pose-moi 10 questions d'oral sur le code pour vérifier que je le comprends.

RÈGLES
Réponds en français. N'affaiblis jamais un critère ni un test. N'invente aucun résultat.
Aucun git push sans mon accord. Un critère non atteint est signalé comme tel.
```

## Prompt court pour comprendre un script avant l'oral
```text
Explique-moi src/<script> bloc par bloc, comme à un étudiant. Pour chaque choix Spark,
dis pourquoi, quelle alternative existe et quelle question le professeur pourrait poser.
Ne modifie aucun fichier.
```
