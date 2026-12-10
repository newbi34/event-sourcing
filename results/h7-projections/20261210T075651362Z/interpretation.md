# H7 — obnova projekcij na agregat

JMH je v eni operaciji obnovil `AccountStateProjection` in
`CustomerAccountsProjection` iz enega toka v pomnilniku. Pri različicah 3 in
10 je bil tok pretvorjen pred začetkom merjenja. Zagon je na JDK 25.0.1
uporabil dve instanci JVM na konfiguracijo, tri ogrevalne in pet merilnih
ponovitev po 500 ms ter 512 MiB velik heap.

| Dogodki na tok | Različica | Čas na agregat (ms) | Napaka JMH pri 99,9 % (ms) |
|---:|---:|---:|---:|
| 500 | 1 | 0,073 | 0,025 |
| 500 | 3 | 0,139 | 0,139 |
| 500 | 10 | 0,176 | 0,237 |
| 5.000 | 1 | 0,964 | 0,558 |
| 5.000 | 3 | 4,477 | 7,853 |
| 5.000 | 10 | 7,789 | 9,651 |

Model uporabi te točkovne ocene za strošek obnove projekcij. Široki intervali
omejujejo primerjave med različicami. Obnova vseh 1.000 agregatov ter branje
in zapis projekcij v PostgreSQL ostajajo predmet celovite meritve.
