# H1 — profil alokacij in GC

JMH 1.37 je na JDK 25.0.1 izmeril 25 kombinacij dolžine toka in globine
produkcijske verige. Pilotni zagon je uporabil eno instanco JVM na kombinacijo,
dve ogrevalni in tri merilne ponovitve po 300 ms ter 512 MiB velik heap.
Podrobnosti zagona in rezultate vsebujejo `jmh-results.json` in `jmh-console.log`.

Pri devetih korakih so alokacije narasle z 0,48 MB na tok pri 100 dogodkih na
23,9 MB pri 5.000 in 47,8 MB pri 10.000 dogodkih. Pri 10.000 dogodkih so bile pri
globinah 1, 3, 6 in 9 izmerjene alokacije 3,5 MB, 12,2 MB, 28,2 MB in 47,8 MB na
tok. Vsak korak kopira tovor, ki vsebuje tudi atribute prejšnjih korakov.

Pri najdaljšem toku in devetih korakih je profiler zabeležil 84 ms GC v treh
merilnih ponovitvah s skupnim ciljnim trajanjem 900 ms. Meritev pokaže visoke
alokacije in merljiv strošek GC. Deleža časa, porabljenega za samo alociranje in
kopiranje, iz teh metrik ni mogoče izračunati.

Ločena linearna prileganja po dolžinah imajo R² med 0,830 in 0,991. Presečišča
so negativna pri štirih od petih dolžin. Graf `residuals.svg` prikazuje odklon
vsake meritve od njene premice. Pilot zato podpira poročanje alokacij po
posameznih kombinacijah, za trdnejšo oceno oblike časovne odvisnosti pa so
potrebne ponovitve z več neodvisnimi zagoni.
