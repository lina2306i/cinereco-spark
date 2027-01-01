# Rapport graphe (small)

## Constats chiffrés
- Graphe biparti : 1068 films, 520 utilisateurs, 52429 notes.
- Graphe de films : 10966 arêtes orientées, 295 composante(s) (Pregel, 15 itérations au plus : 295).
- GBT, RMSE test : 1.0563 sans PageRank, 1.0564 avec (gain -0.0001).

## Top 20 PageRank
| movieId | title | pagerank |
|---|---|---|
| 318 | Shawshank Redemption, The (1994) | 3.526 |
| 296 | Pulp Fiction (1994) | 3.450 |
| 356 | Forrest Gump (1994) | 3.384 |
| 593 | Silence of the Lambs, The (1991) | 3.284 |
| 110 | Braveheart (1995) | 2.861 |
| 480 | Jurassic Park (1993) | 2.844 |
| 2571 | Matrix, The (1999) | 2.777 |
| 527 | Schindler's List (1993) | 2.720 |
| 150 | Apollo 13 (1995) | 2.675 |
| 1 | Toy Story (1995) | 2.584 |
| 589 | Terminator 2: Judgment Day (1991) | 2.576 |
| 260 | Star Wars: Episode IV - A New Hope (1977) | 2.558 |
| 780 | Independence Day (a.k.a. ID4) (1996) | 2.488 |
| 592 | Batman (1989) | 2.465 |
| 50 | Usual Suspects, The (1995) | 2.400 |
| 590 | Dances with Wolves (1990) | 2.400 |
| 457 | Fugitive, The (1993) | 2.397 |
| 2858 | American Beauty (1999) | 2.360 |
| 380 | True Lies (1994) | 2.353 |
| 32 | Twelve Monkeys (a.k.a. 12 Monkeys) (1995) | 2.345 |

## Communautés (3 films ou plus, 15 plus grandes)
| communaute | films | dominant | purete | part_globale |
|---|---|---|---|---|
| 352187318273 | 267 | Comedy | 0.393 | 0.412 |
| 472446402560 | 114 | Drama | 0.596 | 0.420 |
| 463856467977 | 101 | Drama | 0.446 | 0.420 |
| 420906795020 | 81 | Action | 0.407 | 0.310 |
| 154618822664 | 52 | Drama | 0.538 | 0.420 |
| 481036337173 | 35 | Action | 0.514 | 0.310 |
| 386547056650 | 33 | Drama | 0.606 | 0.420 |
| 541165879305 | 30 | Comedy | 0.900 | 0.412 |
| 352187318286 | 21 | Drama | 0.524 | 0.420 |
| 515396075529 | 19 | Drama | 0.842 | 0.420 |
| 197568495630 | 8 | Drama | 0.500 | 0.420 |
| 343597383692 | 7 | Drama | 0.571 | 0.420 |
| 455266533380 | 3 | Animation | 1.000 | 0.064 |

## Tableau communautés x genres
| communaute | Action | Adventure | Animation | Children | Comedy | Crime | Documentary | Drama | Fantasy | Film-Noir | Horror | IMAX | Musical | Mystery | Romance | Sci-Fi | Thriller | War | Western |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 154618822664 | 9 | 6 | 0 | 1 | 25 | 6 | 0 | 28 | 6 | 0 | 4 | 0 | 0 | 6 | 12 | 4 | 13 | 3 | 0 |
| 197568495630 | 1 | 0 | 3 | 2 | 2 | 0 | 1 | 4 | 2 | 0 | 2 | 0 | 2 | 1 | 0 | 0 | 3 | 0 | 0 |
| 343597383692 | 1 | 2 | 1 | 0 | 3 | 3 | 0 | 4 | 1 | 0 | 0 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| 352187318273 | 95 | 82 | 19 | 20 | 105 | 41 | 0 | 102 | 35 | 1 | 25 | 3 | 16 | 14 | 43 | 71 | 77 | 13 | 4 |
| 352187318286 | 5 | 8 | 3 | 3 | 6 | 3 | 0 | 11 | 7 | 0 | 1 | 0 | 0 | 1 | 5 | 1 | 5 | 1 | 0 |
| 386547056650 | 6 | 1 | 1 | 0 | 10 | 10 | 2 | 20 | 1 | 0 | 3 | 1 | 1 | 6 | 3 | 5 | 12 | 3 | 0 |
| 420906795020 | 33 | 31 | 6 | 8 | 27 | 20 | 0 | 30 | 16 | 1 | 3 | 13 | 4 | 9 | 16 | 14 | 28 | 3 | 0 |
| 455266533380 | 2 | 2 | 3 | 0 | 0 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | 0 |
| 463856467977 | 26 | 25 | 13 | 20 | 38 | 15 | 1 | 45 | 11 | 0 | 2 | 3 | 11 | 6 | 31 | 7 | 27 | 6 | 4 |
| 472446402560 | 14 | 15 | 1 | 5 | 38 | 19 | 1 | 68 | 7 | 7 | 4 | 0 | 7 | 15 | 27 | 4 | 24 | 16 | 7 |
| 481036337173 | 18 | 12 | 5 | 5 | 8 | 9 | 0 | 18 | 3 | 0 | 1 | 11 | 1 | 5 | 4 | 11 | 11 | 3 | 1 |
| 515396075529 | 1 | 4 | 1 | 2 | 10 | 2 | 0 | 16 | 3 | 1 | 0 | 1 | 0 | 1 | 8 | 0 | 3 | 0 | 0 |
| 541165879305 | 4 | 4 | 1 | 3 | 27 | 2 | 0 | 10 | 5 | 0 | 0 | 0 | 0 | 2 | 14 | 1 | 0 | 1 | 0 |

## Discussion (à rédiger après lecture des résultats, 10 lignes)
- Une pureté proche de `part_globale` signifie que la communauté ne reflète pas le genre.
- Un PageRank élevé suit surtout la popularité : à comparer au nombre de notes.