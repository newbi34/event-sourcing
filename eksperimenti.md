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
| Število agregatov | 10.000 |
| Število dogodkov na agregat | 100 |
| Skupno število dogodkov | 1.000.000 |
| Število verzij sheme | 3 |
| Format dogodkov | JSON |
| Število ponovitev |  10 + 3 (ogrevanje) |
| Porazdelitev dostopa | Enakomerna in Zipf (s = 1) |

Za eksperimente, ki preučujejo vpliv dolžine toka dogodkov, se bo število dogodkov spreminjalo neodvisno od osnovne konfiguracije.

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
| V3 | 10 |

Nivo V1 predstavlja osnovni primer brez upcastinga. Vsi dogodki so že v trenutni verziji sheme.

### 4.3 Porazdelitev dostopa do agregatov

Uporabljeni bosta dve osnovni porazdelitvi.

Enakomerna porazdelitev (Uniform): Vsak agregat ima enako verjetnost dostopa

Zipfova porazdelitev: Dostopi so neenakomerno porazdeljeni, pri čemer imajo agregati z nižjim rangom večjo verjetnost dostopa.

### 4.4 Razmerje med številom dostopov in številom agregatov

Ta faktor določa, kolikokrat v povprečju dostopamo do agregatov glede na njihovo skupno število.

R = # dostopov / # agregatov

Pri 10.000 agregatih uporabimo naslednje nivoje:

| Nivo | Število dostopov | Razmerje R |
|---|---:|---:|
| R1 | 1.000 | 0,1 |
| R2 | 10.000 | 1 |
| R3 | 50.000 | 5 |
| R4 | 100.000 | 10 |
| R5 | 1.000.000 | 100 |

Pri razmerju R = 0,1 bo dostopano le do manjšega dela agregatov. Pri R = 1 bo število dostopov enako številu agregatov, pri višjih razmerjih pa bo veliko agregatov dostopanih večkrat.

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
| G2 | 3 |
| G3 | 10 |

Pri versioned events bo vsaka verzija zahtevala ustrezen handler. Pri weak schema bo preverjena združljivost med različnimi oblikami dogodkov.

---

## 5. Metrike

### 5.1 Časovne metrike

- Čas rekonstrukcije agregata (vse strategije)
- Čas obnove projekcije (vse strategije)
- Čas migracije (vse strategije)
- Čas deserializacije (vse strategije)
- Čas transformacije (lazy-trnsformation, copy-and-transform)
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

Upcasting povečuje čas rekonstrukcije agregata sorazmerno s številom dogodkov in dolžino verige transformacij. Pri enakem številu dogodkov je dodatna zakasnitev približno linearno odvisna od števila transformacijskih korakov. Predvidevam, da posamezen transformacijski korak povzroči dodatno zakasnitev med 0,1 in 1 µs na dogodek.

Upcaster dela nad deserializiranim JSON drevesom. Čas deserializacije je izmerjen ločeno od časa transformacije.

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
2. Linearni regresijski model med številom transformacijskih korakov in dodatnim časom rekonstrukcije doseže R^2 > 0,90.

Osnovni primer predstavlja rekonstrukcija toka, v katerem so vsi dogodki že v zadnji verziji sheme.

### H2 – Točka preloma

**Raziskovalno vprašanje: RQ3**

Copy-and-transform ima zaradi začetne migracije višji začetni strošek kot upcasting, vendar omogoča hitrejše nadaljnje branje. Po določenem številu polnih rekonstrukcij agregatov postane njegov skupni strošek nižji. Točka preloma se zmanjšuje z večanjem dolžine verige transformacij.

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
1. Lazy transformation doseže nižji skupni strošek kot preostali strategiji pri Zipfovi porazdelitvi.
2. Se njena prednost zmanjša pri enakomerni porazdelitvi.
3. Pri enakomerni porazdelitvi lazy transformation izgubi prednost pred copy-and-transform pri razmerju (R) med 2 in 3.

Posebej se preveri vpliv razmerja med številom dostopov in številom agregatov. Pri velikem številu dostopov se postopoma transformira vedno več agregatov, zaradi česar lahko prednost lazy transformation izgine.

### H4 – Vpliv posnetkov

**Raziskovalno vprašanje: RQ2**

Uporaba posnetkov zmanjša razliko v času rekonstrukcije agregatov med upcastingom in copy-and-transform, saj je treba obdelati samo dogodke, ki nastanejo po zadnjem posnetku.

Če je posnetek ustvarjen vsakih (S) dogodkov, je pričakovano povprečno število dogodkov po zadnjem posnetku približno (S/2), namesto celotnega toka z (E) dogodki. Zato predvidevamo, da se razlika v času rekonstrukcije med upcastingom in copy-and-transform zmanjša približno za faktor: F = 2E / S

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
2. Posnetki ne povzročijo primerljivega zmanjšanja časa obnove projekcije.

Ob spremembi sheme stanja agregata se stari posnetki zavržejo in ponovno zgradijo. Čas invalidacije in ponovne izgradnje posnetkov se meri ločeno in prišteje začetnemu strošku migracije. Čas običajne rekonstrukcije agregatov se meri šele po končani ponovni izgradnji posnetkov.

### H5 – Razcep in združevanje dogodkov

**Raziskovalno vprašanje: RQ2**

Pri razcepu dogodka (1→N) lahko upcasting izvede transformacijo brez ohranjanja dodatnega stanja med dogodki.

Pri združevanju dogodkov (N→1) mora upcaster ohranjati dodatno stanje, kar poveča porabo pomnilnika in lahko povzroči dodatno zakasnitev. Pričakujemo, da bo copy-and-transform pri združevanju dogodkov učinkovitejši z vidika zakasnitve rekonstrukcije in dodatnega delovnega pomnilnika.

Pri združevanju se dogodki povezujejo z enakim identifikatorjem logične spremembe (changeId). Velikost okna (W) določa največjo razdaljo med zaporednima pozicijama dogodkov v toku, ki ju je še dovoljeno združiti. Uporabijo se vrednosti (W = 2, 4, 8, 16).

Če ustreznega para ni mogoče najti znotraj določenega okna ali do konca toka, se dogodek obravnava kot nepopoln par. migracija agregata se označi kot neuspešna, izvorni tok ostane nespremenjen, transformirani tok pa se označi kot neuspešno migriran. Osnovni scenarij bo vseboval pravilno oblikovane pare.

**H5a – Vpliv združevanja na zakasnitev**

Pri združevanju dogodkov (N→1) se zaradi iskanja ustreznih parov in ohranjanja stanja poveča čas transformacije pri upcastingu. Predvidevamo, da se razlika v zakasnitvi med upcastingom in copy-and-transform povečuje z večanjem transformacijskega okna (W).

**Metrike:**
- Čas transformacije.
- Čas rekonstrukcije agregata.
- Čas migracije.
- P95 zakasnitev rekonstrukcije.
- Velikost transformacijskega okna.

**Odločitveno pravilo:**

Hipoteza je podprta, če:
1. Se čas transformacije pri upcastingu povečuje z večanjem velikosti okna (W).
2. Je pri združevanju dogodkov zakasnitev rekonstrukcije pri copy-and-transform nižja kot pri upcastingu za vsaj eno od uporabljenih velikosti okna.

Rezultati se analizirajo za vsako velikost okna posebej.

**H5b – Vpliv združevanja na porabo pomnilnika**

Pri združevanju dogodkov (N→1) mora upcaster začasno hraniti dogodke, ki še nimajo ustreznega para. Predvidevamo, da se največja poraba pomnilnika povečuje z velikostjo transformacijskega okna (W), saj lahko večje okno zahteva hkratno hranjenje večjega števila dogodkov.

**Metrike:**
- Največja poraba pomnilnika med transformacijo.
- Velikost medpomnilnika.
- Število hkrati shranjenih dogodkov.
- Dodatna poraba pomnilnika glede na osnovni primer.

**Odločitveno pravilo:**

Hipoteza je podprta, če:
1. Se največja poraba pomnilnika pri upcastingu povečuje z večanjem velikosti okna (W).
2. Je največja poraba pomnilnika pri copy-and-transform nižja kot pri upcastingu pri združevanju dogodkov.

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

Za versioned events se spreminja tudi število verzij (G1, G3, G10).

Hipoteza je podprta, če:
1. Dodajanje neobveznega atributa pri weak schema ne zahteva transformacije zgodovinskih dogodkov in povzroči zanemarljiv dodatni čas branja glede na osnovni primer.
2. Versioned events pri 10 podprtih verzijah povzroči največ 5 % dodatnega časa rekonstrukcije glede na osnovni primer.
3. Upcasting pri 10 verzijah povzroči dodatno zakasnitev, ki je skladna z napovedjo iz H1. Pri zaporednih transformacijah med 10 verzijami se pričakuje 9 transformacijskih korakov na dogodek.
4. Naklon rasti števila vrstic kode (LOC) glede na število podprtih verzij je pri versioned events večji kot pri upcastingu.

### H7 – priporočilo Overeem et al. (2021)

**Raziskovalno vprašanje**: RQ3

Overeem et al. (2021) priporočajo, da se v zgodnjih fazah razvoja sistema uporabljata predvsem weak schema in versioned events, medtem ko se upcasting in copy-and-transform uvedeta ob večji količini zgodovinskih podatkov oziroma večjem številu sprememb sheme.

Predvidevamo, da imata v zgodnji fazi razvoja sistema (do 3 verzije dogodkov in do 500 dogodkov na agregat) weak schema in versioned events najnižji skupni strošek. V pozni fazi razvoja sistema (10 verzij dogodkov in najmanj 5.000 dogodkov na agregat) pa, da ima copy-and-transform najnižji skupni strošek zaradi nižjega stroška nadaljnjih rekonstrukcij.

**Metrike**:

- Začetni strošek migracije.
- Čas rekonstrukcije agregatov.
- Čas obnove projekcij.
- Skupni čas izvajanja po več polnih rekonstrukcijah.
- Dodatna poraba prostora.
- Število vrstic kode (LOC), namenjenih implementaciji strategije.

**Odločitveno pravilo:**

Za preverjanje hipoteze se uporabita dve skupini konfiguracij:
1. zgodnja faza: do 3 verzije sheme in med 100 in 500 dogodkov.
2. pozna faza: 10 verzij sheme in med 5.000 in 10.000 dogodkov.

Hipoteza je podprta, če:

1. V zgodnji fazi razvoja sistema weak schema pri združljivih spremembah oziroma versioned events pri podpori več verzij dosežeta nižji skupni strošek kot strategije, ki zahtevajo transformacijo zgodovinskih dogodkov.
2. V pozni fazi razvoja sistema copy-and-transform doseže najnižji skupni strošek med primerjanimi strategijami.
3. Se ugotovljena prednost copy-and-transform v pozni fazi ujema z izmerjeno točko preloma iz H2.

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

Stanje računa se izračuna iz dogodkov: začetno stanje določi `AccountOpened`, vplačila in dvigi pa ga spreminjajo. Status računa se spreminja z dogodkoma blokade in odblokade.

### 7.2 Razporeditev dogodkov za T3 in T4

Za T3 se v zgodovini pojavi dogodek `AccountContactDetailsChanged`, ki vsebuje obe spremembi (e-poštni naslov in telefonsko številko). Pri transformaciji se ta dogodek nadomesti z dvema zaporednima dogodkoma: najprej `AccountEmailChanged`, nato `AccountPhoneChanged`. Oba nova dogodka ohranita povezavo z izvirnim dogodkom prek `sourceEventId` in skupnega `changeId`.

Za T4 se dogodka `AccountHolderFirstNameChanged` in `AccountHolderLastNameChanged` generirata kot par, ki predstavlja eno logično spremembo imena. Oba imata enak `changeId` in sta v toku neposredno drug za drugim. Transformacija ju združi v en dogodek `AccountHolderNameChanged`, ki vsebuje `givenName` in `familyName` ter reference na oba izvorna dogodka. V eksperimentu se spreminja razdalja med dogodkoma oziroma velikost transformacijskega okna (2, 4, 8 in 16 dogodkov), vendar se par vedno identificira z `changeId`. Dogodkov z različnima `changeId` se nikoli ne sme združiti.

---

## 8. Eksperimentalno okolje

Naslednja konfiguracija je predlagana referenčna konfiguracija. Pred začetkom meritev je treba zabeležiti dejanske nameščene različice in konfiguracije.

| Komponenta | Predlagana konfiguracija |
|---|---|
| Operacijski sistem | Ubuntu Server 24.04 LTS, 64-bit |
| Java | OpenJDK 21 (zabeležiti natančno izdajo in build) |
| Gradilno orodje | Maven 3.9.x |
| JSON knjižnica | Jackson Databind 2.18.x (zabeležiti natančno različico vseh Jackson modulov) |
| Mikrobenčmarki | JMH 1.37 |
| Podatkovna baza | PostgreSQL 16.x |
| JDBC | PostgreSQL JDBC Driver 42.7.x |
| Pomnilnik PostgreSQL | `shared_buffers` 4 GB; ostale pomembne nastavitve zabeležiti iz `postgresql.conf` |
| VM | Azure D4s_v5: 4 vCPU, 16 GiB RAM |
| Disk | najmanj 64 GB SSD, zabeležiti prepustnost |

Različice v tabeli so ciljna izbira in ne nadomeščajo zapisa dejansko uporabljenih različic. Med vsemi primerjanimi strategijami morajo biti strojna oprema, JVM, konfiguracija podatkovne baze in način dostopa do podatkov enaki.

## 9. Način merjenja

### 9.1 Mikrobenčmarki in meritve od začetka do konca

Mikrobenčmarki posameznih operacij, kot sta upcasting in deserializacija, bodo izvedeni z JMH. Uporabijo se 3 forki, 5 ogrevalnih iteracij in 10 merjenih iteracij na fork. Rezultati se poročajo ločeno po operaciji. JMH se uporabi za izolacijo stroška kode, ne kot nadomestilo za meritve celotnega sistema.

Meritve od začetka do konca (npr. migracija, rekonstrukcija agregatov in obnova projekcij) bodo imele najmanj 3 ogrevalne zagone in 10 merjenih ponovitev za vsako konfiguracijo. Ogrevalni zagoni se ne vključijo v statistiko. Če meritev vključuje gradnjo podatkovne baze ali začetni uvoz, se ta čas poroča ločeno od merjene operacije.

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

Po vsaki merjeni ponovitvi se izvede preverjanje pravilnosti. Vse strategije morajo za enak začetni tok dogodkov ustvariti identično končno stanje agregatov in identične rezultate projekcij.

Pravilnostni test vključuje:
1. enak končna vrednost in status vsakega računa;
2. enake podatke o imetniku in kontaktne podatke;
3. enake rezultate vseh definiranih projekcij;
4. preverjanje, da T3 ohrani obe kontaktni spremembi in njuno povezavo;
5. preverjanje, da T4 združi samo dogodka z enakim `changeId`.

Če pravilnostni test pade, se meritev označi kot neveljavna in se ne vključi v rezultate. Hash se uporablja za učinkovito primerjavo, ob neusklajenosti pa se izpiše tudi podrobna razlika, da je mogoče ugotoviti vzrok.

---

## 11. Projekcije

Za merjenje obnove projekcij bosta implementirani najmanj naslednji projekciji. Obe se zgradita iz celotnega toka dogodkov, ne iz trenutnega stanja agregatov.

| Projekcija | Ključ | Vsebina | Dogodki, ki vplivajo nanjo |
|---|---|---|---|
| `AccountStateProjection` | `accountId` | Trenutno stanje računa: denarno stanje, valuta, status, `customerId`, e-pošta, telefon in ime imetnika | Vsi dogodki, ki spreminjajo stanje računa |
| `CustomerAccountsProjection` | `customerId` | Seznam računov posamezne stranke in osnovni podatki o vsakem računu | `AccountOpened` ter dogodki, ki spremenijo povezavo računa s stranko |

Obnova projekcije pomeni izbris oziroma ponastavitev projekcijske tabele in ponovno predvajanje vseh dogodkov v pravilnem vrstnem redu. Posnetki agregatov se pri obnovi projekcij ne uporabljajo.

---

## 12. Matrika zagonov

Matrika je omejena na reprezentativne kombinacije faktorjev, ne na celoten kartezični produkt vseh nivojev. Tako se zmanjša število zagonov, hkrati pa vsaka hipoteza dobi konfiguracije, ki neposredno preverjajo njeno napoved. Za meritve od začetka do konca je predvidenih 3 ogrevalnih in 10 merjenih ponovitev na konfiguracijo. Število merjenih ponovitev v tabeli ne vključuje ogrevalnih zagonov.

| Hipoteza | Konfiguracije | Št. konfiguracij | Merjene ponovitve / konfiguracijo | Št. merjenih zagonov |
|---|---|---:|---:|---:|
| H1 | 5 dolžin toka (E1–E5) × 3 dolžine verige (V1–V3); JMH za upcasting in deserializacijo | 15 | 10 E2E; JMH: 3 forki × 10 merjenih iteracij | 150 E2E + 450 JMH-forkov |
| H2 | 3 dolžine verige (V1–V3) × 2 strategiji (upcasting, copy-and-transform) | 6 | 10 | 60 |
| H3 | 2 porazdelitvi (uniform, Zipf s=1) × 3 razmerja R (0,1; 1; 10) × 3 strategije | 18 | 10 | 180 |
| H4 | 3 dolžine toka (100, 1.000, 10.000 dogodkov/agregat) × 4 intervali posnetkov × 2 strategiji | 24 | 10 | 240 |
| H5 | T3: 2 strategiji; T4: 4 velikosti okna × 2 strategiji | 10 | 10 | 100 |
| H6 | 3 števila verzij (1, 3, 10) × 2 strategiji (weak schema, versioned events) | 6 | 10 | 60 |
| H7 | 2 števili verzij (3, 10) × 2 dolžini tokov (500, 5.000 dogodkov na agregat) × 3 strategije (weak schema, versioning, copy-and-transform) | 12 | 10 | 120 |
