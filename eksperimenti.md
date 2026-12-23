# Načrt eksperimenta: Primerjava strategij spreminjanja shem v sistemih Event Sourcing

## 1. Raziskovalna vprašanja

- **RQ1:** Kakšna je cena posamezne strategije v osnovnem scenariju?
- **RQ2:** Kako različni dejavniki, kot so dolžina zgodovine dogodkov, porazdelitev dostopa, uporaba posnetkov in kompleksnost transformacij, vplivajo na učinkovitost strategij?
- **RQ3:** Kje je točka preloma med strategijami na branju in na pisanju? Ali meritve potrjujejo priporočilo iz Overeem et al. (2021), da se začne z versioned events in weak schema, upcasting in copy-and-transform pa pride kasneje?

## 2. Strategije

### S1 – Weak schema

Dogodki uporabljajo prilagodljivo shemo, ki dopušča dodajanje novih atributov in ignoriranje neznanih atributov. Starejši dogodki lahko ostanejo nespremenjeni, bralci pa manjkajoče atribute obravnavajo z uporabo privzetih vrednosti.

Strategija ne zahteva eksplicitne transformacije zgodovinskih dogodkov ob dodajanju neobveznih atributov.

Omejitve:
- Preimenovanje, Razcep in združevanje dogodkov ni podprto.

### S2 – Versioned Events

Vsaka sprememba sheme ustvari novo verzijo dogodka. Zgodovinski dogodki ohranijo svojo prvotno obliko, aplikacija pa vsebuje ločene handlerje za posamezne verzije.

Strategija ne zahteva transformacije zgodovinskih dogodkov ob branju, vendar število potrebnih handlerjev narašča s številom verzij.

Omejitve:
- Logika rekonstrukcije mora podpirati vse uporabljene verzije, kompleksnost implementacije narašča s številom verzij.

### S3 – Upcasting

Zgodovinski dogodki se ob branju transformirajo v trenutno verzijo sheme. Transformacije so organizirane v verigo, pri čemer posamezen transformacijski korak pretvori dogodek iz ene verzije v naslednjo.

Zgodovinski dogodki ostanejo v shrambi nespremenjeni.

Omejitve:
- Strošek branja narašča z dolžino verige transformacij.

### S4 – Lazy-transformation

Dogodki oziroma agregati se transformirajo šele ob prvem dostopu. Transformirani podatki se shranijo, tako da naslednji dostopi ne zahtevajo ponovne transformacije.

Strategija se izogne transformaciji neuporabljenih agregatov, vendar povzroči dodatno zakasnitev ob prvem dostopu.

Ob prvem nalaganju se transformira celoten tok agregata. Rezultat se zapiše v paralelno tabelo, za beleženje kateri tokovi so pretvorjeni pa imamo posebno strukturo, ki hrani id agregata ter njegovo verzijo.

Omejitve:
- Prvo branje agregata je počasnejše.
- Potrebna je evidenca že transformiranih podatkov.

### S5 – Copy-and-transform

Dogodki se preberejo iz obstoječe shrambe, transformirajo in zapišejo v novo shrambo. Po uspešni migraciji se branje preusmeri na novo shrambo.
 
Čas obnove projekcije je izmerjen enkrat ločeno ter enkrat skupaj s časom migracije.

Omejitve:
- Začetni strošek migracije je višji.
- Med migracijo je potrebnega dodatnega prostora.
- Migracija v osnovnem toku teče brez sočasnih pisanj.

---

## 3 Začetna konfiguracija

Osnovna konfiguracija eksperimenta:

| Parameter | Vrednost |
|---|---:|
| Število agregatov | min(10.000; (10^7) / E) |
| Število dogodkov na agregat | 100 |
| Skupno število dogodkov | 1.000.000 |
| Število verzij sheme | 4 |
| Format dogodkov | JSON |
| Število ponovitev |  10 + 3 (ogrevanje) |
| Porazdelitev dostopa | Enakomerna in Zipf (s = 1) |

Za eksperimente, ki preučujejo vpliv dolžine toka dogodkov, se bo število dogodkov spreminjalo neodvisno od osnovne konfiguracije.

Za konfiguracijo z dolžino toka E je število agregatov N = min(10.000; floor(10^7 / E)), tako da skupno število dogodkov ne preseže 10^7. Pri E = 100, 1.000, 5.000 in 10.000 to pomeni največ 10.000, 10.000, 2.000 oziroma 1.000 agregatov. Pri H1 in H7 se za meritve uporabi naključni vzorec 1.000 agregatov, izbran s fiksnim semenom. Pri H4 se uporabi vzorec N_H4 = min(1.000; floor(10^7 / (1,5·E))) agregatov, da skupno število dogodkov ostane pod omejitvijo tudi pri največji dolžini toka; pri E = 10.000 je to 666 agregatov.

Dogodki bodo predstavljeni v enotnem formatu JSON. Transformacije bodo izvedene nad deserializiranim JSON-drevesom, pri čemer bodo vse strategije uporabljale enak postopek deserializacije.

---

## 4. Eksperimentalni faktorji in nivoji

### 4.1 Dolžina toka dogodkov

Faktor določa število dogodkov, ki jih je treba obdelati pri rekonstrukciji agregata.

| Nivo | Število dogodkov na agregat |
|---|---:|
| E1 | 100 |
| E2 | 500 |
| E3 | 1.000 |
| E4 | 5.000 |
| E5 | 10.000 |

Ta faktor se uporablja predvsem pri H1 in H4.

### 4.2 Dolžina verige transformacij

Določa število zaporednih transformacij, potrebnih za pretvorbo dogodka v trenutno verzijo sheme.

| Nivo | Število transformacij |
|---|---:|
| V1 | 0 |
| V2 | 3 |
| V3 | 9 |

Nivo V1 predstavlja osnovni primer brez upcastinga. Vsi dogodki so že v trenutni verziji sheme.

### 4.3 Porazdelitev dostopa do agregatov

Uporabljeni bosta dve osnovni porazdelitvi.

Enakomerna porazdelitev (Uniform): Vsak agregat ima enako verjetnost dostopa

Zipfova porazdelitev: Dostopi so neenakomerno porazdeljeni, pri čemer imajo agregati z nižjim rangom večjo verjetnost dostopa.

### 4.4 Razmerje med številom dostopov in številom agregatov

Ta faktor določa, kolikokrat v povprečju dostopamo do agregatov glede na njihovo skupno število.

R = # dostopov / # agregatov

Za H3 se uporabi 10.000 agregatov. Nivoji R in analitično ocenjeni deleži agregatov, prebranih vsaj enkrat, so:

| Porazdelitev | R | Število dostopov | Delež agregatov, prebranih vsaj enkrat |
|---|---:|---:|---:|
| Enakomerna | 0,1 | 1.000 | 9,5 % |
| Enakomerna | 0,25 | 2.500 | 22,1 % |
| Enakomerna | 0,5 | 5.000 | 39 % |
| Enakomerna | 1 | 10.000 | 63 % |
| Enakomerna | 2 | 20.000 | 86,5 % |
| Enakomerna | 5 | 50.000 | 99,3 % |
| Enakomerna | 10 | 100.000 | 100 % |
| Zipf (s = 1) | 0,1 | 1.000 | 5,1 % |
| Zipf (s = 1) | 1 | 10.000 | 28 % |
| Zipf (s = 1) | 10 | 100.000 | 86 % |
| Zipf (s = 1) | 100 | 1.000.000 | 100 % |

Deleži so zaokrožene analitične ocene pri 10.000 agregatih. Uporabljeni nivoji so R = 0,1/0,25/0,5/1/2/5/10 za enakomerno porazdelitev in R = 0,1/1/10/100 za Zipfovo porazdelitev.

Pri A neodvisnih dostopih je pričakovani delež prebranih agregatov (1/N) · Σᵢ [1 − (1 − pᵢ)^A]. Pri enakomerni porazdelitvi je pᵢ = 1/N, pri Zipfovi porazdelitvi s = 1 pa pᵢ = 1/(i · Σⱼ 1/j), kjer vsota teče od 1 do N.

Ta faktor je posebej pomemben za primerjavo lazy transformation z ostalimi strategijami.

### 4.5 Interval posnetkov (Snapshots)

Posnetki omogočajo rekonstrukcijo agregata iz njegovega zadnjega shranjenega stanja in samo dogodkov, ki so nastali po njem.

| Nivo | Interval posnetkov |
|---|---:|
| S0 | Brez posnetkov |
| S1 | Vsakih 100 dogodkov |
| S2 | Vsakih 500 dogodkov |
| S3 | Vsakih 1.000 dogodkov |

Ob spremembi sheme stanja agregata se stari posnetki zavržejo in ponovno zgradijo.

### 4.6 Vrsta transformacije sheme

Za preverjanje vpliva kompleksnosti spremembe sheme bodo uporabljeni naslednji primeri:

| Nivo | Vrsta spremembe | Primer |
|---|---|---|
| T1 | Dodajanje atributa | Dodajanje atributa `email` |
| T2 | Preimenovanje | `firstName` → `givenName` |
| T3 | Razcep (1→N) | `AddressChanged` → `StreetChanged` + `CityChanged` |
| T4 | Združevanje (N→1) | `FirstNameChanged` + `LastNameChanged` → `FullNameChanged` |

Pri združevanju se uporabijo različne velikosti medpomnilnika oziroma transformacijskega okna:

| Nivo | Velikost okna |
|---|---:|
| W1 | 2 dogodka |
| W2 | 4 dogodki |
| W3 | 8 dogodkov |
| W4 | 16 dogodkov |

### 4.7 Število verzij dogodkov

Ta faktor se uporablja pri primerjavi weak schema in versioned events.

| Nivo | Število verzij |
|---|---:|
| G1 | 1 |
| G2 | 4 |
| G3 | 10 |

**Odstopanje pri izvedbi H6 in H7.** V dejanski matriki zagonov je srednji nivo
G2 enak 3. Pri H6 so bile uporabljene verzije 1, 3 in 10, pri H7 pa 3 in 10.
Prvotni načrt je navajal 4 verzije. Meritev zato ne ponavljamo. Pri interpretaciji
navedemo dejansko uporabljene nivoje. Tri verzije še vedno izpolnjujejo pogoj
zgodnje faze H7 (do 4 verzije).

Pri versioned events bo vsaka verzija zahtevala ustrezen handler. Pri weak schema bo preverjena združljivost med različnimi oblikami dogodkov.

---

## 5. Metrike

### 5.1 Časovne metrike

- Čas rekonstrukcije agregata (vse strategije)
- Čas obnove projekcije (vse strategije)
- Čas migracije (vse strategije)
- Čas deserializacije (vse strategije)
- Čas transformacije (upcasting, lazy-transformation, copy-and-transform)
- Čas prvega branja (lazy-transformation)
- P95 zakasnitve (vse strategije)
- Čas na dogodek (vse strategije)
- Čas na transformacijski korak (upcasting)

### 5.2 Prostorske metrike

- Velikost shrambe (vse strategije)
- Dodatna poraba prostora (copy-and-transform, lazy-transformation)
- Največja poraba prostora (vse strategije)
- Poraba pomnilnika (vse strategije)
- Velikost medpomnilnika (upcasting ((N→1)))

### 5.3 Metrike števila operacij

- Število transformiranih dogodkov (lazy-transformation)
- Število transformiranih agregatov (lazy-transformation)
- Odstotek transformiranih agregatov (lazy-transformation)
- Število dodatnih zapisov (lazy-transformation)
- Število branj iz shrambe

- Število ustvarjenih posnetkov

### 5.4 Metrike kompleksnosti implementacije

- Število vrstic kode, namenjenih strategiji
- Število implementiranih handlerjev
- Število dodatnih podatkovnih struktur
- Število posebnih primerov, ki jih mora implementacija obravnavati

Te metrike bodo uporabljene kot dopolnilna ocena kompleksnosti implementacije in ne kot neposredno merilo zmogljivosti.

---

## 6. Hipoteze

### H1 – Strošek upcastinga

**Raziskovalno vprašanje: RQ2**

Upcasting povečuje čas rekonstrukcije agregata sorazmerno s številom dogodkov in dolžino verige transformacij. Pri enakem številu dogodkov je dodatna zakasnitev približno linearno odvisna od števila transformacijskih korakov. Predvidevamo, da posamezen transformacijski korak povzroči dodatno zakasnitev med 0,1 in 1 µs na dogodek.

Upcaster dela nad deserializiranim JSON drevesom. Čas deserializacije je izmerjen ločeno od časa transformacije.

Vsak korak verige obdela vsak dogodek, ne glede na njegov tip, na primer s spremembo ovojnice ali dodajanjem atributa, ki velja za vse tipe. Delež dogodkov, ki se pretvarjajo, je parameter eksperimenta (p). Za H1 je p = 100 %, da se strošek koraka ne razredči. Pri realnih sistemih je ta delež praviloma manjši, kar je treba upoštevati pri posploševanju rezultatov.

**Metrike:**
- Čas rekonstrukcije brez upcastinga.
- Čas rekonstrukcije z upcastingom.
- Dodatni čas rekonstrukcije.
- Dodatni čas na dogodek.
- Dodatni čas na transformacijski korak.
- Čas deserializacije, merjen ločeno.

**Odločitveno pravilo:**

Hipoteza je podprta, če:
1. Izmerjeni naklon regresijskega modela znaša med 0,1 in 1 µs na dogodek na transformacijski korak.
2. JMH meritve pri 0, 1, 3, 6 in 9 korakih pokažejo linearno zvezo med številom korakov in dodatnim časom (R^2 > 0,90). Pet nivojev omogoča smiselnejšo oceno regresije kot samo tri točke.

Meritve od začetka do konca pri 0, 3 in 9 korakih preverijo, ali se trend pokaže tudi pri rekonstrukciji celotnega sistema; iz teh treh točk se ne uveljavlja samostojen prag R^2.

Osnovni primer predstavlja rekonstrukcija toka, v katerem so vsi dogodki že v zadnji verziji sheme.

### H2 – Točka preloma

**Raziskovalno vprašanje: RQ3**

Copy-and-transform ima zaradi začetne migracije višji začetni strošek kot upcasting, vendar omogoča hitrejše nadaljnje branje. Po določenem številu polnih rekonstrukcij agregatov postane njegov skupni strošek nižji. Točka preloma se zmanjšuje z večanjem dolžine verige transformacij.

Primerjava H2 uporablja samo verigi dolžine 3 in 9 pri strategijah upcasting in copy-and-transform. V1 nima dodatnega stroška upcastinga, zato pri njem ni točke preloma in se uporabi kot osnovni primer za izračun dodatnega stroška.

**Metrike:**
- Čas začetne migracije.
- Čas rekonstrukcije z upcastingom.
- Čas rekonstrukcije po migraciji.
- Skupni čas po več ponovitvah.
- Dodatna poraba prostora.
- Število rekonstrukcij do točke preloma.

**Odločitveno pravilo:**

Najprej se iz posameznih komponent izračuna napovedana točka preloma:

k = (cena migracije na dogodek) / (dodatna cena upcastinga na dogodek pri enem predvajanju)

Nato se napoved preveri z dejanskimi ponovitvami rekonstrukcije.

Hipoteza je podprta, če:
1. Izmerjeni točka preloma je največ 25 % oddaljena od teoretično izračunane napovedi.
2. Se točka preloma zmanjšuje z večanjem dolžine verige transformacij.

Med migracijo se dodatno spremlja začasna poraba prostora.

Polno predvajanje je definirano kot rekonstrukcija vseh agregatov iz celotne zgodovine njihovih dogodkov.

### H3 – Vpliv porazdelitve dostopa na lazy transformation

**Raziskovalno vprašanje: RQ2**

Pri neenakomerni porazdelitvi dostopa do agregatov (Zipfova porazdelitev) ima lazy transformation nižji skupni strošek kot copy-and-transform in upcasting, saj se transformirajo samo agregati, do katerih dejansko dostopamo. Pri enakomerni porazdelitvi dostopa se njegova prednost zmanjša ali izgine.

V H3 se v shrambo dogodkov ne dodajajo novi dogodki. Pri primerjavi z upcastingom se dodatni strošek upcastinga na branje napove iz pilotnih meritev. Pri 100 dogodkih in 3 korakih znaša njegova začetna ocena 30–300 µs na branje (100 × 3 × 0,1–1 µs). Prvo branje pri lazy transformation ima pribitek M_L nad stroškom ponovljenega branja. Ob enakem osnovnem strošku branja je predvideno število branj do izenačenja z upcastingom n* = ceil(M_L / ΔT_U), kjer je ΔT_U izmerjeni dodatni strošek upcastinga na branje. M_L in ΔT_U se ocenita v pilotnih meritvah, napoved pa se primerja z izmerjenim številom branj posameznega agregata.

**Metrike:**
- Skupni čas izvajanja.
- Čas začetne migracije.
- Čas posameznega branja.
- P95 zakasnitve prvega branja agregata.
- Število in odstotek transformiranih agregatov.
- Število transformiranih dogodkov.
- Število dodatnih zapisov.
- Dodatna poraba prostora.

**Odločitveno pravilo:**

Skupni strošek je definiran kot:

čas migracije + vsota časov vseh branj + čas dodatnih pisanj

Primerjajo se vse tri strategije:
- Upcasting.
- Copy-and-transform.
- Lazy transformation.

Uporabita se enakomerna porazdelitev in Zipfova porazdelitev s parametrom s=1, pri različnih razmerjih števila dostopov proti številu agregatov.

Hipoteza je podprta, če:
1. Pri Zipfovi porazdelitvi lazy transformation doseže nižji skupni strošek kot preostali strategiji pri R ≤ 3. Pri višjih R se izmeri in poroča, pri kateri vrednosti njegova prednost izgine.
2. Se njena prednost zmanjša pri enakomerni porazdelitvi.
3. Pri enakomerni porazdelitvi se točka preloma med lazy transformation in copy-and-transform napove iz meritev. M_L je dodatni strošek prvega lazy branja glede na ponovljeno branje, M_B je strošek paketne migracije na agregat, c pa skupni osnovni strošek branja. Na agregat sta stroška približno R · c + (1 − e⁻ᴿ) · M_L in R · c + M_B. Če velja 0 < M_B < M_L, je napoved R* = −ln(1 − M_B/M_L). Če M_B ≥ M_L, model pri pozitivnih R ne napove končnega prehoda v korist copy-and-transform.

Za točko 3 se izmerjeni prelom primerja z napovedjo. Poročata se zadnji testirani nivo R s prednostjo lazy transformation in prvi nivo brez nje, če ju zajeti nivoji razmejijo. Če se izmerjena ponovljena branja po strategijah razlikujejo, se v tabeli stroškov uporabita ločeni meritvi.

Posebej se preveri vpliv razmerja med številom dostopov in številom agregatov. Pri velikem številu dostopov se postopoma transformira vedno več agregatov, zaradi česar lahko prednost lazy transformation izgine.

### H4 – Vpliv posnetkov

**Raziskovalno vprašanje: RQ2**

Uporaba posnetkov zmanjša razliko v času rekonstrukcije agregatov med upcastingom in copy-and-transform, saj je treba obdelati samo dogodke, ki nastanejo po zadnjem posnetku.

Za H4 se dolžine tokov za vzorec N_H4 agregatov generirajo enakomerno in neodvisno v intervalu [0,5·E; 1,5·E], tako da je pričakovana povprečna dolžina E. Vzorec se izbere s fiksnim semenom. Pri ostalih hipotezah dolžine tokov ostanejo fiksne. Če je S < E, je zaradi porazdelitve dolžin pričakovano povprečno število dogodkov po zadnjem posnetku približno S/2. Zato je pričakovani faktor zmanjšanja razlike v času rekonstrukcije med upcastingom in copy-and-transform F = Δt brez posnetka / Δt s posnetkom = 2E / S. S0 (brez posnetkov) je osnovni primer in se zanj F ne izračuna.

Pri aktivnih posnetkih (S > 0) se kombinacije, pri katerih je S ≥ E, izločijo. Pri E = 100 ostane samo S0; pri E = 1.000 ostanejo S0, S1 in S2; pri E = 10.000 ostanejo vsi štirje nivoji. To je skupaj 8 veljavnih kombinacij E–S.

Posnetki ne odpravijo potrebe po obdelavi celotne zgodovine dogodkov pri obnovi projekcije.

**Metrike:**
- Čas rekonstrukcije agregata brez in z posnetki.
- Čas obnove projekcije.
- Število dogodkov v agregatu.
- Število dogodkov po zadnjem posnetku.
- Čas gradnje posnetka.
- Čas invalidacije in ponovne izgradnje posnetka.

**Časovnica scenarija:**
1. Ustvarijo se agregati in njihovi dogodkovni tokovi v prvotni verziji sheme.
2. Med nastajanjem dogodkov se periodično ustvarjajo posnetki.
3. Po ustvarjanju celotne zgodovine se uvede nova verzija sheme.
4. Obstoječi posnetki se zavržejo.
5. Posnetki se ponovno zgradijo iz zgodovinskih dogodkov. Pri upcastingu se dogodki med rekonstrukcijo pretvorijo v trenutno verzijo sheme.
6. Po končani ponovni izgradnji se izvedejo meritve časa rekonstrukcije agregatov in obnove projekcij.

Čas ponovne izgradnje posnetkov se meri ločeno in prišteje začetnemu strošku prilagoditve strategije. Čas običajne rekonstrukcije agregatov se meri šele po končani ponovni izgradnji posnetkov.

**Odločitveno pravilo:**

Primerjata se upcasting in copy-and-transform pri naslednjih konfiguracijah:
- Brez posnetkov.
- Posnetek na vsakih 100 dogodkov.
- Posnetek na vsakih 500 dogodkov.
- Posnetek na vsakih 1.000 dogodkov.

Hipoteza je podprta, če:
1. Izmerjeni faktor zmanjšanja razlike v času rekonstrukcije od napovedanega faktorja odstopa za največ 50 %.

Ob spremembi sheme stanja agregata se stari posnetki zavržejo in ponovno zgradijo. Čas invalidacije in ponovne izgradnje posnetkov se meri ločeno in prišteje začetnemu strošku migracije. Čas običajne rekonstrukcije agregatov se meri šele po končani ponovni izgradnji posnetkov.

### H5 – Razcep in združevanje dogodkov

**Raziskovalno vprašanje: RQ2**

Pri razcepu dogodka (1→N) lahko upcasting izvede transformacijo brez ohranjanja dodatnega stanja med dogodki.

Pri združevanju dogodkov (N→1) mora upcaster ohranjati dodatno stanje, kar lahko poveča zakasnitev rekonstrukcije. Copy-and-transform isto logiko združevanja izvede med migracijo, ne pa ob branju. H5a primerja zakasnitev branja po migraciji, H5b pa največje število dogodkov v medpomnilniku pri obeh strategijah.

Pri združevanju se dogodki povezujejo z enakim identifikatorjem logične spremembe (changeId). Velikost okna (W) določa največjo razdaljo med zaporednima pozicijama dogodkov v toku, ki ju je še dovoljeno združiti. Uporabijo se vrednosti (W = 2, 4, 8, 16).

Pri H5 se zakasnitev po migraciji primerja med upcastingom in copy-and-transform. Copy-and-transform pri branju ne transformira dogodkov, ne glede na vrsto spremembe; njegovo migracijsko trajanje se poroča ločeno in ni del primerjave časa branja.

Če ustreznega para ni mogoče najti znotraj določenega okna ali do konca toka, se dogodek obravnava kot nepopoln par. migracija agregata se označi kot neuspešna, izvorni tok ostane nespremenjen, transformirani tok pa se označi kot neuspešno migriran. Osnovni scenarij bo vseboval pravilno oblikovane pare.

**H5a – Vpliv združevanja na zakasnitev**

H5a preverja, ali je razlika v času rekonstrukcije po migraciji med upcastingom in copy-and-transform pri združevanju (T4) večja kot pri razcepu (T3) ter ali se ta razlika pri T4 povečuje z večanjem okna W. Označimo ΔT3 = T_upcasting,T3 − T_copy,T3 in ΔT4(W) = T_upcasting,T4(W) − T_copy,T4(W).

**Metrike:**
- Čas transformacije.
- Čas rekonstrukcije agregata.
- Čas migracije (poroča se ločeno od časa branja).
- P95 zakasnitev rekonstrukcije.
- Velikost transformacijskega okna.

**Odločitveno pravilo:**

Hipoteza je podprta, če:
1. Je ΔT4(W) večji od ΔT3.
2. ΔT4(W) narašča z večanjem W.

Čas rekonstrukcije pri copy-and-transform se meri po zaključeni migraciji. Rezultati se analizirajo za vsako velikost okna posebej.

**H5b – Vpliv združevanja na porabo pomnilnika**

Pri združevanju dogodkov (N→1) se pari določijo z changeId in se ne prekrivajo. Združeni dogodek se postavi na mesto prvega dogodka para, zato je treba do prihoda drugega hraniti prvi dogodek in vse vmesne dogodke. Pri oknu W je tako največ W dogodkov v medpomnilniku. Copy-and-transform pri migraciji uporabi isto logiko združevanja in isti medpomnilnik, vendar ga izvede enkrat; upcasting ga uporabi med rekonstrukcijo branja.

**Metrike:**
- Največje število dogodkov v medpomnilniku, zabeleženo s števcem v kodi.
- Velikost medpomnilnika in sprememba porabe Java heapa, poročani samo, če presegata šum med ponovitvami.

**Odločitveno pravilo:**

Hipoteza je podprta, če:
1. Števec potrdi, da največje število medpomnjenih dogodkov narašča z W in ne preseže W.
2. Za isto W je največje število medpomnjenih dogodkov pri copy-and-transform med migracijo enako kot pri upcastingu med rekonstrukcijo.

Rezultati se interpretirajo ločeno za zakasnitev in porabo pomnilnika.

### H6 – Weak schema in versioned events

**Raziskovalno vprašanje: RQ1**

Weak schema ima pri dodajanju atributa zanemarljivo dodatno ceno ob branju, preimenovanja, razcepa in združevanja pa ne podpira. Versioned events nima pretvorbe ob branju, zato se kompleksnost kode (število handlerjev) linearno povečuje s številom verzij.

**Metrike:**
- Čas branja dogodkov.
- Čas rekonstrukcije agregatov.
- Čas deserializacije.
- Število implementiranih handlerjev.
- Kompleksnost kode.
- Podpora posameznim vrstam sprememb sheme.

**Odločitveno pravilo:**

Primerjajo se različne vrste sprememb:
1. Dodajanje atributa.
2. Preimenovanje atributa.
3. Razcep dogodka (1→N).
4. Združevanje dogodkov (N→1).

Za versioned events se spreminja tudi število verzij (G1, G2, G3).

Hipoteza je podprta, če:
1. Dodajanje neobveznega atributa pri weak schema ne zahteva transformacije zgodovinskih dogodkov in povzroči največ 5 % dodatnega časa branja glede na osnovni primer.
2. Versioned events pri 10 podprtih verzijah povzroči največ 5 % dodatnega časa rekonstrukcije glede na osnovni primer.
3. Upcasting pri 10 verzijah povzroči dodatno zakasnitev, ki je skladna z napovedjo iz H1. Prehod skozi 10 zaporednih verzij zahteva 9 transformacijskih korakov na dogodek, zato se rezultat primerja z devet-koračno meritvijo H1.
4. Naklon rasti števila vrstic kode (LOC) glede na število podprtih verzij je pri versioned events večji kot pri upcastingu.

Pri T2, T3 in T4 weak schema spremembe ne podpira, zato je iz teh primerjav izločena; ne izvaja se niti njen pravilnostni test. Kvantitativna primerjava weak schema z drugimi strategijami se izvede pri T1.

### H7 – priporočilo Overeem et al. (2021)

**Raziskovalno vprašanje**: RQ3

Overeem et al. (2021) priporočajo, da se v zgodnjih fazah razvoja sistema uporabljata predvsem weak schema in versioned events, medtem ko se upcasting in copy-and-transform uvedeta ob večji količini zgodovinskih podatkov oziroma večjem številu sprememb sheme.

Predvidevamo, da imata v zgodnji fazi razvoja sistema (do 4 verzije dogodkov in do 500 dogodkov na agregat) weak schema in versioned events najnižji skupni strošek. V pozni fazi razvoja sistema (10 verzij dogodkov in najmanj 5.000 dogodkov na agregat) pa, da ima copy-and-transform najnižji skupni strošek zaradi nižjega stroška nadaljnjih rekonstrukcij.

H7 primerja štiri strategije: weak schema, versioned events, upcasting in copy-and-transform. Da lahko sodeluje tudi weak schema, je vseh sprememb v zaporedju različic dodajanje neobveznih atributov; 3 različice vsebujejo 2 taka dodatka, 10 različic pa 9. Zaporedje ne vključuje preimenovanj, razcepov ali združevanj.

Pri vseh konfiguracijah se meritve izvedejo na vzorcu 1.000 agregatov s fiksnim semenom.

**Metrike**:

- Začetni strošek migracije.
- Čas rekonstrukcije agregatov.
- Čas obnove projekcij.
- Skupni strošek kot funkcija števila polnih rekonstrukcij k.
- Dodatna poraba prostora.
- Število vrstic kode (LOC), namenjenih implementaciji strategije.

**Odločitveno pravilo:**

Za preverjanje hipoteze se uporabita dve skupini konfiguracij:
1. zgodnja faza: do 4 verzije sheme in med 100 in 500 dogodkov.
2. pozna faza: 10 verzij sheme in med 5.000 in 10.000 dogodkov.

Za strategijo s je skupni strošek po k polnih rekonstrukcijah C_s(k) = M_s + k · (R_s + P_s), kjer je M_s začetni strošek migracije, R_s čas rekonstrukcije agregatov, P_s pa čas obnove projekcij. Krivulje in presečišča se poročajo za k; za upcasting proti copy-and-transform se presečišče primerja tudi z napovedjo iz H2.

Pri copy-and-transform začetni strošek M_s vključuje obnovo obeh projekcij po migraciji. Za P_s se izmeri obnova iz dogodkov, ki jih strategija uporablja pri poznejšem branju. Komponentna napoved uporablja izmerjeno obnovo v pomnilniku na agregat za izvirne in že pretvorjene dogodke. Celovita meritev zajame vseh 1.000 agregatov ter vhod in izhod projekcij. Napoved za weak schema in versioned events uporablja osnovni strošek branja, rekonstrukcije in projekcij. Meritve obeh strategij preverijo to predpostavko.

Hipoteza je podprta, če:

1. V zgodnji fazi razvoja sistema imata weak schema in versioned events nižji C_s(k) kot upcasting in copy-and-transform.
2. V pozni fazi se copy-and-transform po izmerjenem presečišču izkaže za strategijo z najnižjim C_s(k).
3. Presečišče med upcastingom in copy-and-transform v pozni fazi je skladno s točko preloma, izmerjeno v H2.

---

## 7. Domena – Bančni računi

Eksperiment uporablja poenostavljeno domeno bančnih računov. En agregat `BankAccount` predstavlja en bančni račun, njegova zgodovina pa je zaporedje dogodkov, ki spreminjajo stanje tega računa. Prenosi med računi niso vključeni, saj bi zahtevali obravnavo transakcij, ki posegajo v več agregatov.

| Faktor | Izbira |
|---|---|
| Domena | Bančni računi |
| Agregat | `BankAccount` |
| Identifikator agregata | `accountId` |
| Format dogodkov | JSON |
| Skupna ovojnica | `eventId`, `accountId`, `eventType`, `version`, `timestamp`, `data` |
| T1 | Dodajanje atributa `ownerEmail` |
| T2 | Preimenovanje `ownerId` v `customerId` |
| T3 | `AccountContactDetailsChanged` → `AccountEmailChanged` + `AccountPhoneChanged` |
| T4 | `AccountHolderFirstNameChanged` + `AccountHolderLastNameChanged` → `AccountHolderNameChanged` |

### 7.1 Tipi dogodkov in porazdelitev

Tok dogodkov bo generiran sintetično. Predlagana porazdelitev tipov dogodkov je naslednja. odstotki se nanašajo na število dogodkov v osnovnem toku.

| Tip dogodka | Delež | Namen |
|---|---:|---|
| `AccountOpened` | 1 % | Ustvari račun in določi začetne podatke |
| `MoneyDeposited` | 35 % | Poveča stanje računa |
| `MoneyWithdrawn` | 30 % | Zmanjša stanje računa |
| `AccountBlocked` | 5 % | Spremeni status računa v blokiran |
| `AccountUnblocked` | 5 % | Odblokira račun |
| `AccountContactDetailsChanged` | 10 % | Spremeni kontaktne podatke, uporablja se za T3 |
| `AccountHolderFirstNameChanged` | 7 % | Spremeni ime imetnika, uporablja se za T4 |
| `AccountHolderLastNameChanged` | 7 % | Spremeni priimek imetnika, uporablja se za T4 |

`AccountOpened` se pojavi samo enkrat v zgodovini posameznega agregata in je zato izjema od naključno generirane porazdelitve. Pri generiranju se najprej ustvari dogodek odprtja, nato pa se preostali dogodki razporedijo glede na navedene deleže, normalizirane na preostalo število dogodkov. Zaporedje dogodkov mora biti za vse strategije enako zato uporabimo seed.

Generator med ustvarjanjem dogodkov spremlja stanje in status računa ter upošteva domenska pravila. `MoneyWithdrawn` ustvari le za aktivni račun in za znesek, ki ne preseže trenutnega stanja; `AccountBlocked` ustvari le za aktiven račun, `AccountUnblocked` pa le za blokiranega. Če je predlagani tip dogodka v trenutnem stanju nedovoljen, generator ponovno izbere med dovoljenimi tipi po njihovih utežeh. Zato so deleži v tabeli ciljne uteži, dejanski deleži pa se lahko nekoliko razlikujejo in se zabeležijo.

Generator za takšno ponovno izbiro uporabi samostojne tipe dogodkov, da ohrani že razporejene pare imen. Pri ponovnem izboru dviga določi znesek v veljavnem razponu. Ob koncu vsakega generiranja zabeleži seme, število in dolžino tokov, razdaljo T4 ter dejanska števila in deleže tipov.

Stanje računa se izračuna iz dogodkov: `AccountOpened` določi začetno stanje, valuto in povezavo s stranko ter račun odpre v aktivnem statusu; valuta in povezava se v preostalem toku ne spreminjata. Vplačila in veljavni dvigi spreminjajo stanje, status pa se spreminja z dovoljenimi prehodi blokade in odblokade.

### 7.2 Razporeditev dogodkov za T3 in T4

Za T3 se v zgodovini pojavi dogodek `AccountContactDetailsChanged`, ki vsebuje obe spremembi (e-poštni naslov in telefonsko številko). Pri transformaciji se ta dogodek nadomesti z dvema zaporednima dogodkoma: najprej `AccountEmailChanged`, nato `AccountPhoneChanged`. Oba nova dogodka ohranita povezavo z izvirnim dogodkom prek `sourceEventId` in skupnega `changeId`.

Za T4 se dogodka `AccountHolderFirstNameChanged` in `AccountHolderLastNameChanged` v osnovnem toku generirata kot sosednji par, ki predstavlja eno logično spremembo imena. Oba imata enak `changeId`. V scenarijih H5 generator vstavi med par W − 1 drugih dogodkov, tako da sta njuni poziciji v toku oddaljeni W; uporabljene vrednosti so W = 2, 4, 8 in 16. Vmesni dogodki spreminjajo polja, neodvisna od imena imetnika, pari pa se ne prekrivajo. Transformacija ju združi v en dogodek `AccountHolderNameChanged`, ki vsebuje `givenName` in `familyName` ter reference na oba izvorna dogodka. Združeni dogodek se postavi na mesto prvega dogodka para, zato transformacija do prihoda drugega dogodka medpomni prvi dogodek in vse vmesne dogodke, nato pa izpiše vmesne dogodke v prvotnem vrstnem redu. Par se določi izključno z `changeId`; dogodkov z različnima `changeId` se nikoli ne združi.

Za primerljivost H5 uporablja enako število parov pri vseh štirih oknih. Število je omejeno na ⌊(E − 1)/17⌋, saj par z vmesnimi dogodki pri W = 16 zasede 17 mest poleg dogodka odprtja. Pri E = 100 to pomeni pet parov pri vsakem W.

---

## 8. Eksperimentalno okolje

Naslednja konfiguracija je predlagana referenčna konfiguracija. Pred začetkom meritev je treba zabeležiti dejanske nameščene različice in konfiguracije.

| Komponenta | Predlagana konfiguracija |
|---|---|
| Operacijski sistem | Ubuntu Server 26.04 LTS, 64-bit |
| Java | OpenJDK 21 LTS (zabeležiti natančno izdajo in build) |
| Heap JVM | `-Xms4g -Xmx4g` za referenčne zagone JMH in celovite eksperimente |
| Gradilno orodje | Maven 3.9.x |
| JSON knjižnica | Jackson Databind 2.18.x (zabeležiti natančno različico vseh Jackson modulov) |
| Mikrobenčmarki | JMH 1.37 |
| Podatkovna baza | PostgreSQL 18.x |
| JDBC | PostgreSQL JDBC Driver 42.7.x |
| Nastavitve PostgreSQL | `shared_buffers` 4 GB. Zabeležiti tudi `io_method`, `io_workers` in `effective_io_concurrency`. |
| VM | Google Compute Engine `n2-standard-4`: 4 vCPU, 16 GiB RAM |
| Disk | najmanj 64 GB SSD, zabeležiti dejanski tip diska za WAL in nastavljeno zmogljivost diska |

Največja konfiguracija je omejena na 10^7 dogodkov. Ob grobi oceni 400–500 B na dogodek skupaj z indeksi to pomeni približno 4–5 GB za podatke in indekse. Med copy-and-transform, ko sočasno obstajata izvorni in ciljni zapis, je pričakovana zasedenost približno 8–10 GB. Po tej oceni 64-GB disk zadošča. Dejansko porabo je treba zabeležiti pri največji konfiguraciji.

Različice v tabeli so ciljna izbira in ne nadomeščajo zapisa dejansko uporabljenih različic. Med vsemi primerjanimi strategijami morajo biti strojna oprema, JVM, konfiguracija podatkovne baze in način dostopa do podatkov enaki.

Kalibracijske meritve JMH in PostgreSQL 18 tečejo neposredno v istem gostujočem Ubuntu sistemu na referenčni VM. JDBC se poveže prek zanke na VM, podatki PostgreSQL pa so na priklopljenem SSD Persistent Disk. Pilotni zagoni na Windows, v Docker Desktop ali WSL2 so razvojni rezultati. Kalibracija uporabi ločeno zbrane Linux meritve z JDK 21.

Zabeležijo se dejanski tip VM, cona in regija. Sinhronizacija WAL se izmeri ločeno z `pg_test_fsync` na istem datotečnem sistemu kot `pg_wal`. Med časovnimi meritvami na VM ne tečejo druge merilne naloge, JFR pa se vklopi v ločenem profilirnem zagonu.

## 9. Način merjenja

### 9.1 Mikrobenčmarki in meritve od začetka do konca

Mikrobenčmarki posameznih operacij, kot sta upcasting in deserializacija, bodo izvedeni z JMH. Uporabijo se 3 forki, 5 ogrevalnih iteracij in 10 merjenih iteracij na fork. Rezultati se poročajo ločeno po operaciji. JMH se uporabi za izolacijo stroška kode, ne kot nadomestilo za meritve celotnega sistema.

Meritve od začetka do konca (npr. migracija, rekonstrukcija agregatov in obnova projekcij) bodo imele najmanj 3 ogrevalne zagone in 10 merjenih ponovitev za vsako konfiguracijo. Ogrevalni zagoni se ne vključijo v statistiko. Pravilnostni test se izvede zunaj merjenega časovnega intervala; njegov čas se ne prišteva času nobene operacije in se po potrebi poroča ločeno. Če meritev vključuje gradnjo podatkovne baze ali začetni uvoz, se tudi ta čas poroča ločeno od merjene operacije.

### 9.2 Pomnilnik

- JFR (Java Flight Recorder) se uporabi za analizo alokacij in profiliranje porabe pomnilnika.
- Največja poraba Java heapa se zabeleži iz GC-logov oziroma podatkov o največji zasedenosti heapa.
- Ločeno se poroča največja poraba medpomnilnika pri transformacijah N→1.
- Po potrebi se spremlja tudi poraba pomnilnika procesa PostgreSQL; ta se ne sme zamenjevati s porabo Java heapa.

### 9.3 Predpomnilnik podatkovne baze

Primarni scenarij bo uporabljal topel predpomnilnik PostgreSQL. Pred merjenjem se izvede ogrevalni dostop do podatkov, ki bodo vključeni v meritev. Vse strategije morajo uporabljati enak postopek ogrevanja in enak obseg podatkov.

---

Za vsako konfiguracijo se poroča mediana desetih merjenih ponovitev in 95-% interval zaupanja. Primerjave med strategijami se izvajajo na enakih vhodnih podatkih in enakih konfiguracijah.

---

## 10. Pravilnostni test

Po vsaki merjeni ponovitvi se izvede preverjanje pravilnosti zunaj merjenega časovnega intervala. Test se izvede samo za kombinacije strategije in vrste spremembe, ki jih strategija podpira. Weak schema je pri T2–T4 izločena iz primerjav in testa, ker teh sprememb ne podpira. Za vsako veljavno kombinacijo morajo strategije za enak začetni tok dogodkov ustvariti identično končno stanje agregatov in identične rezultate projekcij.

Pravilnostni test vključuje:
1. enak končna vrednost in status vsakega računa;
2. enake podatke o imetniku in kontaktne podatke;
3. enake rezultate vseh definiranih projekcij;
4. preverjanje, da T3 ohrani obe kontaktni spremembi in njuno povezavo;
5. preverjanje, da T4 združi samo dogodka z enakim `changeId`.

Če pravilnostni test pade, se meritev označi kot neveljavna in se ne vključi v rezultate.

Avtomatizirani testi preverjajo enakost projekcij `AccountStateProjection` in `CustomerAccountsProjection` med izvirnimi tokovi in vsemi implementiranimi upcasting transformacijami. Testi za weak schema in versioned events preverjajo rekonstrukcijo in obnovo projekcij iz starejših in novejših oblik dogodkov. Integracijski testi s PostgreSQL preverjajo atomarnost copy-and-transform ter shranjevanje, osveževanje in sočasno branje pri lazy transformation. Izvajalnik `ExperimentRunner` izvede preverjanje stanja, projekcij in povezav T3/T4 zunaj merjenega časa. Neveljavne ponovitve zabeleži v surove rezultate in jih izloči iz povzetka.

---

## 11. Projekcije

Za merjenje obnove projekcij bosta implementirani najmanj naslednji projekciji. Obe se zgradita iz celotnega toka dogodkov, ne iz trenutnega stanja agregatov.

| Projekcija | Ključ | Vsebina | Dogodki, ki vplivajo nanjo |
|---|---|---|---|
| `AccountStateProjection` | `accountId` | Trenutno stanje računa: denarno stanje, valuta, status, `customerId`, e-pošta, telefon in ime imetnika; valuta se določi ob odprtju in se ne spreminja | Vsi dogodki, ki spreminjajo stanje računa; valuta in `customerId` se prebereta iz `AccountOpened` |
| `CustomerAccountsProjection` | `customerId` | Seznam računov posamezne stranke in osnovni podatki o vsakem računu | Samo `AccountOpened`, ki določi začetno povezavo računa s stranko |

Obnova projekcije pomeni izbris oziroma ponastavitev projekcijske tabele in ponovno predvajanje vseh dogodkov v pravilnem vrstnem redu. Posnetki agregatov se pri obnovi projekcij ne uporabljajo.

---

## 12. Matrika zagonov

Matrika je omejena na reprezentativne kombinacije faktorjev, ne na celoten kartezični produkt vseh nivojev. Tako se zmanjša število zagonov, hkrati pa vsaka hipoteza dobi konfiguracije, ki neposredno preverjajo njeno napoved. Za meritve od začetka do konca je predvidenih 3 ogrevalnih in 10 merjenih ponovitev na konfiguracijo. Število merjenih ponovitev v tabeli ne vključuje ogrevalnih zagonov.

Ocene trajanja so načrtovalske, ne izmerjene vrednosti. Predpostavljajo efektivno prepustnost 50.000 obdelanih dogodkov/s na ciljni VM in 10 s na JMH iteracijo. Vključujejo ogrevalne zagone, uvoz oziroma obnovo potrebnih podatkov in pravilnostne teste; testni čas ni del merjenih operacij. V ocene je vključen približno 20-% pribitek za pripravo, zapisovanje in variabilnost, ne vključujejo pa časa implementacije. Po pilotnem zagonu jih je treba posodobiti.

| Hipoteza | Konfiguracije | Št. konfiguracij | Merjene ponovitve / konfiguracijo | Št. merjenih zagonov | Ocena trajanja (h) |
|---|---|---:|---:|---:|---:|
| RQ1 – osnovna primerjava | Osnovna konfiguracija; vseh 5 strategij | 5 | 10 | 50 | 1 |
| H1 | E2E: 5 dolžin toka (E1–E5) × 3 verige (0/3/9); JMH upcasting: 5 dolžin toka × 5 verig (0/1/3/6/9); JMH deserializacija: 5 dolžin toka | 15 E2E + 25 JMH upcasting + 5 JMH deserializacija | 10 E2E; JMH: 3 forki × 10 merjenih iteracij (in 5 ogrevalnih) | 150 E2E + 90 JMH-forkov (75 + 15) | 9 |
| H2 | 2 dolžini verige (3/9) × 2 strategiji (upcasting, copy-and-transform); V1 je samo osnovni primer | 4 | 10 | 40 | 1 |
| H3 | 11 kombinacij porazdelitve in R (7 enakomernih + 4 Zipfove) × 3 strategije | 33 | 10 | 330 | 34 |
| H4 | Vzorec N_H4 agregatov s fiksnim semenom (1.000, razen pri E=10.000: 666); dolžine toka se generirajo enakomerno v [0,5·E; 1,5·E]; 8 veljavnih kombinacij E–S × 2 strategiji | 16 | 10 | 160 | 10 |
| H5 | T3: 2 strategiji; T4: 4 velikosti okna × 2 strategiji | 10 | 10 | 100 | 2 |
| H6 | 3 števila verzij (1, 3, 10) × 2 strategiji (weak schema, versioned events), pri T1 | 6 | 10 | 60 | 1 |
| H7 | Vzorec 1.000 agregatov s fiksnim semenom; 2 števili verzij (3, 10) × 2 dolžini tokov (500, 5.000 dogodkov na agregat) × 4 strategije (weak schema, versioning, upcasting, copy-and-transform); samo dodajanje atributov | 16 | 10 | 160 | 7 |

**Skupna ocenjena poraba časa: 65 ur.** To ustreza povprečno približno 9,3 ure na dan v obdobju 14.–20. 12. in je izvedljivo ob predpripravljeni implementaciji ter nočnih oziroma neprekinjenih zagonih.

## 13. Naknadna analiza in dodatne meritve

Odločitve o prvotnih hipotezah temeljijo na napovedih v `results/reference/cost-model-v2.txt`
in prvotnih referenčnih meritvah. Po analizi teh meritev je pripravljen naknadni
model s kvadratno zvezo med globino verige in dodatnim časom transformacije ter
ločeno ceno branja izvirnih, pretvorjenih in leno shranjenih dogodkov. Za upcasting
in copy-and-transform se točka preloma oceni kot
k* = M / (T_transform − ΔT_branje), če je imenovalec pozitiven.

Za H4 se poroča absolutna razlika časa rekonstrukcije na agregat s 95-% intervalom
zaupanja. F ostane merilo prvotne hipoteze. Če interval imenovalca vsebuje nič,
ocena faktorja ni zanesljivo določena.

Dodatni zagoni na isti referenčni VM preverijo razlage iz prvotnih meritev.
Vsaka konfiguracija ima tri ogrevalne in deset merjenih ponovitev.

| Naknadni eksperiment | Sprememba glede na prvotni zagon |
|---|---|
| H2 | 9 zaporednih preimenovanj neobveznega atributa z enako dolgimi imeni (`rename0` do `rename9`). Izvorni dogodek vsebuje en tak atribut. Obe strategiji uporabita isto verigo, 10.000 agregatov s 100 dogodki in 50 ciklov popolne rekonstrukcije. Preveri se velikost JSONB pred in po migraciji. |
| H3 in RQ1 | V izoliranih tabelah za lazy transformation se uporabi celoštevilski `migration_id` (vrednost 1). Porazdelitve dostopa, seme, verzije in konfiguracije ostanejo enake prvotnim meritvam. |
| H4 | Vseh 16 prvotnih konfiguracij se izvede v isti JVM, najprej blok copy-and-transform, nato upcasting. Preveri se vpliv vrstnega reda. |

Naknadne meritve se označijo z `--posthoc` in shranijo pod
`results/reference/posthoc/experiment/`. Ocenjeni dodatni čas na VM je približno
20 ur. Izidi prvotnih hipotez ostanejo vezani na prvotni zagon in model v2.
