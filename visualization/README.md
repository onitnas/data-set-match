# Elasticsearch e Kibana

Spark carica il modello già addestrato e calcola le probabilità di vittoria
del match. Elasticsearch conserva ogni aggiornamento; Kibana interroga quei
documenti per mostrarli. La dashboard non esegue addestramento o inferenza.

## Tabellone tennis in Canvas

Apri [Tabellone tennis](http://localhost:5601/app/canvas/workpad/workpad-tabellone-tennis/page/1)
e seleziona una coppia di giocatori nella colonna **Incontri**. All’apertura viene
proposto il match con l’offset più recente. Il link di ciascun incontro conserva
la selezione anche dopo un aggiornamento della pagina.

Fai clic sul nome o sulla foto di un giocatore nel tabellone. Sotto **Incontri**
si apre la sua scheda con i set e i game vinti nella partita. Fai clic
sull’avversario per confrontare i valori, oppure su **Chiudi**.

Per gli incontri con un profilo disponibile, la scheda mostra anche ranking,
vittorie, sconfitte e titoli in singolare nella stagione del torneo. Logstash
legge i profili da `training/data/players` all’avvio e associa le statistiche
ai nuovi aggiornamenti tramite gli ID dei due giocatori. Dopo aver aggiornato
i file con `python -m training.fetch_players`, riavvia Logstash per rileggerli.
Gli incontri già archiviati senza profilo mostrano le statistiche del match.

Il tabellone legge foto, servizio, punti e risultati dei set da `tennis-scores`.
Il grafico mostra fino a 100 snapshot di `tennis-predictions` per l’incontro,
in ordine di offset. Le due curve rappresentano i due giocatori. Quando la
previsione si riferisce a uno snapshot precedente, il pannello mostra il
punteggio di quella previsione. A partita conclusa compare il vincitore.

### Avviare la diretta di prova

1. Con `TENNIS_WEBSOCKET_URL=ws://host.docker.internal:3000/tennis/live`
   nel file `.env`, avvia i servizi dalla radice del progetto:
   `docker compose up -d filebeat spark-streaming kibana`.
2. In Mockoon apri [ws.json](../ingestion/data/ws.json) e premi **Start server**.
   L’ambiente legge un frame dalla cartella `ws/` ogni 5 secondi. Alcuni frame
   consecutivi riportano lo stesso punteggio. Il replay termina al frame
   indicato da `lastIndex` nel data bucket `replayState` (326 nel replay
   attuale) e continua a mostrare il risultato finale. Se cambi i file del
   replay, imposta `lastIndex` sul numero dell’ultimo frame disponibile.
   Per ripartire dal primo frame, ferma e riavvia il server Mockoon.
3. Nel workpad apri **View → Auto refresh settings**, digita `5s`
   in **Set a custom interval** e premi **Set**.
   All’apertura di una nuova scheda, verifica che il refresh sia attivo.
   Per verificare il flusso guarda anche **Aggiornato alle**, che indica l’ora
   del messaggio Kafka mostrato. Il pulsante di aggiornamento nella barra
   di Canvas permette di verificare subito l’ultimo punteggio. Il refresh
   chiude l’eventuale scheda giocatore aperta.

Per installarlo su un altro Kibana 9.5.5, apri **Stack Management → Saved Objects
→ Import** e scegli [data-set-match-dashboard.ndjson](data-set-match-dashboard.ndjson).
Apri quindi il workpad **Tabellone tennis** in **Canvas**. Per le sue query
Vega e Canvas usano direttamente gli indici `tennis-scores` e
`tennis-predictions`. L’import del workpad richiede che gli indici siano
alimentati separatamente da Logstash e Spark.

Per aggiornare un tabellone già importato, usa lo stesso spazio Kibana e
sovrascrivi gli oggetti esistenti durante l’import. Il file aggiorna sia il
workpad sia la visualizzazione Vega.

## General Dashboard e Discover

Per visualizzare le previsioni in **Dashboards** o **Discover**, importa
[general_dashboard.ndjson](general_dashboard.ndjson) nello stesso spazio Kibana
che usi per aprirli. L’export include **General Dashboard** e la Data View
**Data Set Match Prediction**, che usa l’indice `tennis-predictions` e il
campo temporale `iso_timestamp`. In **Discover**, seleziona questa Data View
e un intervallo temporale che includa i documenti.

## Configurazione

Non viene installato un template per `tennis-predictions`: Elasticsearch
assegna automaticamente i tipi ai nuovi campi quando riceve i documenti.
Spark aspetta che Elasticsearch superi il controllo di salute prima di partire.
Gli indici e i template eventualmente già presenti conservano la propria
configurazione. Controllare il mapping effettivo prima di configurare le
viste e i grafici Kibana, in particolare il tipo di `timestamp`.

Kibana usa la stessa versione di Elasticsearch, `9.5.5`, e lo raggiunge
su `http://elasticsearch:9200` nella rete Compose. Le porte pubblicate sono
`127.0.0.1:9200` e `127.0.0.1:5601`; l'ambiente locale ha autenticazione
disattivata. Dashboard e viste dati sono conservate nel volume Elasticsearch.

Per conservare gli oggetti usa `docker compose down` e riavvia lo stesso progetto.
L’opzione `-v` elimina anche il volume Elasticsearch.

La sessione Spark configura `es.nodes`, `es.port` e `es.nodes.wan.only`.
Dopo l'inferenza, Spark scrive le previsioni con il sink streaming Elasticsearch.

```python
output.writeStream.format("es") \
    .option("es.mapping.id", "document_id") \
    .option("es.spark.dataframe.write.null", "true") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint) \
    .trigger(processingTime="5 seconds") \
    .start(elasticsearch_index)
```

## Documenti e recupero

Spark registra nel checkpoint i micro-batch completati. Al riavvio, gli eventi
da rielaborare vengono scritti con gli stessi ID basati su topic, partizione e offset.

## Avvio e verifica

Dalla radice, con modello e storico giocatori già disponibili in
`training/artifacts/model` e `training/data/processed/player_history.json`:

```bash
docker compose config -q
docker compose up --build -d filebeat spark-streaming kibana
docker compose ps -a
docker compose logs -f --tail 30 spark-streaming
```

Il comando avvia anche Logstash, Kafka, Elasticsearch e Kibana tramite le
dipendenze Compose. `spark-ml` è il training offline e non serve in questo avvio.
`kafka-init` deve terminare con codice 0;
gli altri servizi restano attivi. Per la sola visualizzazione dei dati già
salvati basta `docker compose up -d kibana`.

Spark deve mostrare `previsioni salvate in tennis-predictions` quando riceve
eventi. Elasticsearch è accessibile su `http://localhost:9200`:

```bash
curl -s 'http://localhost:9200/_cluster/health?pretty'
curl -s 'http://localhost:9200/tennis-scores/_count?pretty'
curl -s 'http://localhost:9200/tennis-predictions/_count?pretty'
curl -s 'http://localhost:9200/tennis-predictions/_search?size=3&sort=timestamp:desc&pretty'
curl -s 'http://localhost:5601/api/status'
```

Apri [Tabellone tennis](http://localhost:5601/app/canvas/workpad/workpad-tabellone-tennis/page/1)
per seguire la diretta. In [General Dashboard](http://localhost:5601/app/dashboards#/view/133faf11-21c3-4265-be0a-a0008b16cfa8)
scegli un intervallo temporale che includa le previsioni salvate.

## Modificare e salvare la dashboard

Dopo aver modificato il tabellone in Canvas, salva il workpad. Per conservarlo
nel repository, esportalo insieme alla visualizzazione incorporata.

```bash
curl -fsS -X POST 'http://localhost:5601/api/saved_objects/_export' \
  -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  --data '{"objects":[{"type":"canvas-workpad","id":"workpad-tabellone-tennis"}],"includeReferencesDeep":true}' \
  -o visualization/data-set-match-dashboard.ndjson
```

Per importare il tabellone su un’installazione vuota, esegui il comando seguente.

```bash
curl -fsS -X POST 'http://localhost:5601/api/saved_objects/_import' \
  -H 'kbn-xsrf: true' --form file=@visualization/data-set-match-dashboard.ndjson
```
