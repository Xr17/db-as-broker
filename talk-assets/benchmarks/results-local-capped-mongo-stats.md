# Benchmarks — db-queue-poc (local-capped-mongo-stats)

_Généré le 2026-06-03T08:17:27.700949_

Machine : Mac OS X / 2 CPU / 2048 MB heap

## Bench 12 — Mongo stats sous le capot à workers extrêmes

Diagnostic des stats Mongo pendant un run à 2000 workers, 50 ms/job, 30s. Sampling `db.serverStatus()` toutes les 1000 ms.

Préload : 1800000 jobs. K adaptatif : 400.

### Mode `NO_BUCKET` — K=0

- **throughput** : 636 msg/s
- **processed** : 21363 jobs en 30s
- `max_wt_write_out` : 128
- `max_wt_read_out` : 19
- `max_queue_writers` : 1763
- `max_queue_readers` : 0
- `max_conns_active` : 1996
- `max_conns_current` : 2009
- `median_wt_write_out` : 128
- `median_queue_writers` : 1610
- `max_wt_cache_pct` : 82.8
- `median_op_update_per_s` : 639.5242451967064
- `median_write_conflicts_per_s` : 16920.411985018727
- `total_write_conflicts` : 26172.325976230903

### Mode `BUCKETED_32` — K=32

- **throughput** : 3111 msg/s
- **processed** : 94235 jobs en 30s
- `max_wt_write_out` : 128
- `max_wt_read_out` : 0
- `max_queue_writers` : 1285
- `max_queue_readers` : 0
- `max_conns_active` : 2003
- `max_conns_current` : 2011
- `median_wt_write_out` : 127
- `median_queue_writers` : 199
- `max_wt_cache_pct` : 80.1
- `median_op_update_per_s` : 3166.169154228856
- `median_write_conflicts_per_s` : 2093.2594644506003
- `total_write_conflicts` : 1972.7520435967303

### Mode `BUCKETED_ADAPTIVE` — K=400

- **throughput** : 3572 msg/s
- **processed** : 107969 jobs en 30s
- `max_wt_write_out` : 128
- `max_wt_read_out` : 0
- `max_queue_writers` : 953
- `max_queue_readers` : 0
- `max_conns_active` : 1985
- `max_conns_current` : 2009
- `median_wt_write_out` : 127
- `median_queue_writers` : 233
- `max_wt_cache_pct` : 86.5
- `median_op_update_per_s` : 3615.9203980099505
- `median_write_conflicts_per_s` : 235.7142857142857
- `total_write_conflicts` : 128.96825396825398



