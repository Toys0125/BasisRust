# Avatar delivery during image sharing at 1,000 moving clients

On one Linux loopback host, a headless observer saw all 999 remote avatars move at least one meter in every run. Clients used random walks, 20 ms movement intervals with 10% jitter, 128 bytes of additional avatar data and 128-byte Scene messages at 5 Hz. The PGO server had six physical cores and the bots had two. Each run had its own server, a 45-second warmup and a 60-second avatar measurement window.

| Workload | Avatar update gap p95 | Scene recipient rejects | Observer Scene delivery | Server CPU, cores |
| --- | ---: | ---: | ---: | ---: |
| Control | 93.3 ms | 0 | 100.00% | 6.53 |
| Image transfer 1 | 93.7 ms | 0 | 99.68% | 6.60 |
| Image transfer 2 | 92.9 ms | 0 | 100.00% | 6.57 |

Eight of the moving clients participated in image sharing. Three uploaded one 5 MiB JPEG each, paced at 2 Mbit/s of aggregate recipient payload per uploader. The observer also uploaded and received images. In each run recipients verified 41.4 MiB between checkpoints 58 seconds apart inside the measurement window, with progress in every ten-second interval. All 12 live deliveries and all nine subsequent cached deliveries completed, totaling 105 MiB per run. There were zero missing or duplicate chunks, integrity errors, image egress drops or reliable retransmits.

The server was trained and qualified at 250 clients. Its measured build came from d17ac787c9acb6485a666ae2b61ff13e1cfd143a (binary SHA-256 88ee8e70685b67b4239819c9434b0b24ded8347edb0ee9c2f8e7fc5bf3d3c78e). The measurements predate subsequent changes to ACK timing, keepalive scheduling, avatar cycle adaptation and fixed-MTU handling. The measurements cover live uploads to a small group. Cache replay finished after the avatar window. Full-room image broadcasts and WAN connections would need separate measurements.
