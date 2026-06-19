# Benchmarks — db-queue-poc (atlas-m30-metrics)

_Généré le 2026-06-03T22:13:05.492816_

Machine : Mac OS X / 14 CPU / 12288 MB heap

## Bench 23 — Atlas metrics serverStatus sampling (BUCKETED 500w × 50ms × 30s)

500 workers · job 50 ms · 30s · sampling 1s · BUCKETED K=32.

Sampling MongoDB `serverStatus` toutes les secondes pour identifier où le mur se forme (CPU mongod, tickets WT, connections, RAM cache).

### Débit moyen : **949 msg/s**

| t (s) | Débit roll | WT write out / avail | WT read out / avail | WT cache MB | Conn current / avail | Net in/out KB/s | Δ writeConflicts | mem MB |
|------:|----------:|---------------------:|--------------------:|-----------:|---------------------:|----------------:|----------------:|-------:|
| 1 | 1029 | 0 / 0 | 0 / 0 | 1606 | 188 / 2812 | 0 / 0 | 0 | 2549 |
| 2 | 1033 | 0 / 0 | 0 / 0 | 1613 | 188 / 2812 | 1919 / 4210 | 378 | 2549 |
| 3 | 267 | 0 / 0 | 0 / 0 | 1614 | 188 / 2812 | 525 / 1241 | 82 | 2549 |
| 4 | 414 | 0 / 0 | 0 / 0 | 1616 | 188 / 2812 | 642 / 1597 | 95 | 2549 |
| 5 | 217 | 0 / 0 | 0 / 0 | 1617 | 188 / 2812 | 447 / 1353 | 119 | 2551 |
| 6 | 1237 | 0 / 0 | 0 / 0 | 1612 | 188 / 2812 | 2054 / 4719 | 425 | 2549 |
| 7 | 1118 | 0 / 0 | 0 / 0 | 1618 | 188 / 2812 | 2042 / 4274 | 449 | 2549 |
| 8 | 1296 | 0 / 0 | 0 / 0 | 1624 | 188 / 2812 | 2115 / 4794 | 500 | 2549 |
| 9 | 1228 | 0 / 0 | 0 / 0 | 1629 | 188 / 2812 | 2255 / 5022 | 265 | 2549 |
| 10 | 1180 | 0 / 0 | 0 / 0 | 1633 | 188 / 2812 | 1961 / 4608 | 547 | 2549 |
| 11 | 1221 | 0 / 0 | 0 / 0 | 1637 | 188 / 2812 | 2085 / 4708 | 496 | 2549 |
| 12 | 914 | 0 / 0 | 0 / 0 | 1636 | 188 / 2812 | 1445 / 3424 | 306 | 2549 |
| 13 | 1320 | 0 / 0 | 0 / 0 | 1630 | 188 / 2812 | 2302 / 5106 | 288 | 2549 |
| 14 | 984 | 0 / 0 | 0 / 0 | 1620 | 188 / 2812 | 1772 / 3971 | 470 | 2549 |
| 15 | 1218 | 0 / 0 | 0 / 0 | 1627 | 188 / 2812 | 2088 / 4726 | 354 | 2551 |
| 16 | 1255 | 0 / 0 | 0 / 0 | 1633 | 188 / 2812 | 1964 / 4451 | 419 | 2549 |
| 17 | 363 | 0 / 0 | 0 / 0 | 1624 | 188 / 2812 | 731 / 1835 | 101 | 2549 |
| 18 | 264 | 0 / 0 | 0 / 0 | 1626 | 188 / 2812 | 394 / 1112 | 75 | 2549 |
| 19 | 358 | 0 / 0 | 0 / 0 | 1627 | 188 / 2812 | 479 / 1517 | 73 | 2549 |
| 20 | 743 | 0 / 0 | 0 / 0 | 1631 | 188 / 2812 | 1407 / 3075 | 230 | 2549 |
| 21 | 986 | 0 / 0 | 0 / 0 | 1632 | 188 / 2812 | 1681 / 3910 | 334 | 2549 |
| 22 | 994 | 0 / 0 | 0 / 0 | 1635 | 182 / 2818 | 1714 / 3884 | 309 | 2549 |
| 23 | 1113 | 0 / 0 | 0 / 0 | 1640 | 182 / 2818 | 1651 / 3686 | 299 | 2549 |
| 24 | 1330 | 0 / 0 | 0 / 0 | 1624 | 182 / 2818 | 2078 / 4924 | 433 | 2549 |
| 25 | 1206 | 0 / 0 | 0 / 0 | 1631 | 183 / 2817 | 2068 / 5097 | 349 | 2551 |
| 26 | 1414 | 0 / 0 | 0 / 0 | 1635 | 183 / 2817 | 2169 / 4915 | 588 | 2551 |
| 27 | 524 | 0 / 0 | 0 / 0 | 1635 | 183 / 2817 | 1092 / 2600 | 220 | 2551 |
| 28 | 1150 | 0 / 0 | 0 / 0 | 1630 | 183 / 2817 | 1802 / 4228 | 387 | 2551 |
| 29 | 1141 | 0 / 0 | 0 / 0 | 1639 | 183 / 2817 | 1837 / 4444 | 402 | 2553 |
| 30 | 1352 | 0 / 0 | 0 / 0 | 1629 | 183 / 2817 | 1937 / 4360 | 394 | 2553 |

### Lecture rapide

- **WT tickets write `out`** : si ≪ 0, le serveur n'est PAS le goulet (tickets dispos = il pourrait absorber plus)
- **WT tickets read `out`** : idem pour les `find`
- **Connections `current`** : si proche de `available`, pool driver max
- **WT cache** : si ≪ max, pas un problème RAM
- **writeConflicts Δ** : si bas, contention applicative résolue (BUCKETED OK)
- **Net in/out** : taille du trafic — utile pour spot un payload trop gros

### Moyennes sur la fenêtre stable (t ∈ [5, 28s])

| Métrique | Moyenne |
|---|---:|
| throughput_rolling | 984,7 |
| wt_write_out | 0,0 |
| wt_write_avail | 0,0 |
| wt_read_out | 0,0 |
| wt_read_avail | 0,0 |
| wt_cache_used_mb | 1628,6 |
| conn_current | 186,4 |
| conn_available | 2813,6 |
| net_in_kbs | 1658,2 |
| net_out_kbs | 3830,8 |
| write_conflicts_delta | 334,8 |
| mongod_resident_mb | 2549,5 |


