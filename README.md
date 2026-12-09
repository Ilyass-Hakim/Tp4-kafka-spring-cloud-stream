# Page Analytics — Streaming temps réel avec Kafka & Spring Cloud Stream

![Java](https://img.shields.io/badge/Java-25-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1.3-6DB33F?logo=springboot&logoColor=white)
![Spring Cloud](https://img.shields.io/badge/Spring%20Cloud-2025.1-6DB33F?logo=spring&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streams-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Application **orientée événements** qui traite en temps réel des événements de consultation de pages web (`PageEvent`).

Les événements sont publiés dans **Apache Kafka**, consommés par des fonctions **Spring Cloud Stream** et agrégés à la volée par **Kafka Streams** (nombre de visites par page, sur des fenêtres de 5 secondes). Les résultats s'affichent en direct sur un tableau de bord web, alimenté par **Server-Sent Events**.

---

## Fonctionnalités

- **Producteur REST** : `GET /publish` crée un événement et l'envoie dans le topic de son choix, avec `StreamBridge`.
- **Consommateur** : `pageEventConsumer` lit le topic `T2` et affiche chaque événement reçu.
- **Producteurs automatiques** : `pageEventSupplier` génère un événement toutes les 200 ms (topic `T3`). `fluxSupplier` envoie des messages avec une clé UUID (topic `T11`).
- **Analytics temps réel** : `kStreamFunction` compte les visites par page sur des fenêtres de 5 s et publie le résultat dans `T4`.
- **Tableau de bord** : `GET /analytics` diffuse les compteurs chaque seconde (SSE), et `index.html` les trace en courbes animées.

---

## Architecture

```mermaid
flowchart LR
    U(["Navigateur"])

    subgraph APP["Application Spring Boot :8080"]
        CTRL["PageEventController<br/>/publish · /analytics"]
        CONS["pageEventConsumer"]
        SUP["pageEventSupplier"]
        FLUX["fluxSupplier"]
        KS["kStreamFunction<br/>Kafka Streams"]
        STORE[("count-store<br/>fenêtres de 5 s")]
    end

    subgraph KAFKA["Broker Kafka :9092"]
        T2(["T2"])
        T3(["T3"])
        T4(["T4"])
        T11(["T11"])
    end

    U -->|"GET /publish"| CTRL
    CTRL -->|"StreamBridge"| T2
    T2 --> CONS
    SUP -->|"toutes les 200 ms"| T3
    FLUX -->|"clé UUID"| T11
    T3 --> KS
    KS --> STORE
    KS --> T4
    STORE -->|"Interactive Queries"| CTRL
    CTRL -->|"SSE /analytics"| DASH["index.html<br/>Smoothie Charts"]
    DASH --> U
```

### Topics

| Topic | Producteur | Consommateur | Contenu |
|---|---|---|---|
| `T2` | `PageEventController` (`/publish`) | `pageEventConsumer` | `PageEvent` (JSON) |
| `T3` | `pageEventSupplier` | `kStreamFunction` | `PageEvent` (JSON) |
| `T4` | `kStreamFunction` | console Kafka | clé = page, valeur = nombre de visites (`Long`) |
| `T11` | `fluxSupplier` | console Kafka | `PageEvent` (JSON), clé UUID |

### Traitement Kafka Streams

```mermaid
flowchart LR
    A["T3<br/>PageEvent"] --> B["map<br/>(page, durée)"]
    B --> C["groupByKey"]
    C --> D["windowedBy<br/>fenêtres de 5 s"]
    D --> E["count<br/>count-store"]
    E --> F["toStream + map<br/>(page, total)"]
    F --> G["T4"]
```

Le state store `count-store` est interrogé chaque seconde par `/analytics` (*Interactive Queries*). Le tableau de bord n'a donc pas besoin de relire Kafka.

---

## Modèle de données

```mermaid
classDiagram
    class PageEvent {
        <<record>>
        String name
        String user
        Date date
        long duration
    }
```

Exemple d'événement :

```json
{ "name": "P1", "user": "U1", "date": "2026-12-09T22:19:50.551Z", "duration": 4789 }
```

---

## API

URL de base : `http://localhost:8080`

| Méthode | Endpoint | Description |
|---|---|---|
| `GET` | `/publish?name={page}&topic={topic}` | Publie un `PageEvent` dans le topic indiqué |
| `GET` | `/analytics` | Flux SSE : nombre de visites par page, chaque seconde |
| `GET` | `/index.html` | Tableau de bord temps réel |
| `GET` | `/actuator` | Endpoints de supervision (santé des binders, etc.) |

---

## Démonstration

### 1. Kafka en local : ZooKeeper

Démarrage du serveur ZooKeeper, qui coordonne le broker Kafka.

![ZooKeeper](captures/01-zookeeper.png)

### 2. Kafka en local : producteur et consommateur console

Les messages saisis dans le producteur (topic `R4`) sont reçus immédiatement par le consommateur. Ils sont envoyés sans clé, d'où le `null` affiché.

![Console locale](captures/03-console-producer-consumer.png)

### 3. Kafka avec Docker : conteneurs

Les conteneurs `zookeeper` et `broker` sont lancés avec `docker compose up -d`, et le broker est exposé sur le port `9092`.

![Conteneurs Docker](captures/04-docker-conteneurs.png)

### 4. Kafka avec Docker : producteur et consommateur console

Échange de messages sur le topic `R2`, à l'intérieur du conteneur du broker.

![Console Docker](captures/05-docker-console.png)

### 5. Producteur REST

`/publish?name=P1&topic=T2` crée l'événement, l'envoie dans `T2` et le renvoie en JSON.

![Publish](captures/06-producer-publish.png)

### 6. Consommateur

`pageEventConsumer` reçoit l'événement publié dans `T2`.

![Consumer](captures/07-consumer.png)

### 7. Analytics Kafka Streams

Pour chaque fenêtre de 5 s, `kStreamFunction` affiche la page et son nombre de visites.

![Kafka Streams](captures/08-kafka-streams.png)

### 8. Flux SSE `/analytics`

Chaque seconde, le serveur envoie les compteurs de la fenêtre courante.

![Analytics SSE](captures/09-analytics-sse.png)

### 9. Tableau de bord temps réel

Une courbe par page (vert : `P1`, rouge : `P2`), mise à jour en continu.

![Dashboard](captures/10-dashboard.png)

---

## Stack technique

| Couche | Technologies |
|---|---|
| Langage | Java 25 |
| Framework | Spring Boot 4.1.3, Spring Web MVC, Spring Boot Actuator |
| Streaming | Spring Cloud Stream 2025.1 (binders Kafka et Kafka Streams), Kafka Streams, Project Reactor |
| Messagerie | Apache Kafka, ZooKeeper |
| Front-end | HTML, JavaScript, Smoothie Charts, Server-Sent Events |
| Infrastructure | Docker Compose (images Confluent 7.3.0) |
| Build | Maven |

---

## Démarrage

### Prérequis

- JDK 25
- Maven 3.9+ (ou un IDE comme IntelliJ IDEA)
- Docker Desktop, **ou** Kafka 3.x installé en local (le mode ZooKeeper n'existe plus dans Kafka 4)

### 1. Démarrer Kafka

**Avec Docker :**

```bash
docker compose up -d
```

**Ou en local (Windows), depuis le dossier d'installation de Kafka :**

```bat
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
bin\windows\kafka-server-start.bat config\server.properties
```

### 2. Lancer l'application

```bash
mvn spring-boot:run
```

### 3. Tester

- Publier un événement : http://localhost:8080/publish?name=P1&topic=T2
- Suivre le flux SSE : http://localhost:8080/analytics
- Ouvrir le tableau de bord : **http://localhost:8080/index.html**

Pour lire les résultats agrégés du topic `T4` (valeurs de type `Long`) :

```bash
docker exec --interactive --tty bdcc-kafla-broker kafka-console-consumer --bootstrap-server broker:9092 --topic T4 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

> Toutes les commandes Kafka utiles (mode local et Docker) sont regroupées dans [`commands.txt`](commands.txt).

### Dépannage sous Windows

| Problème | Solution |
|---|---|
| `'wmic' n'est pas reconnu` au démarrage du broker | Exécuter `set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G` avant `kafka-server-start.bat` |
| Le broker s'arrête : *all log dirs have failed* | Supprimer `C:\tmp\kafka-logs` et `C:\tmp\zookeeper`, puis démarrer avec `--override log.cleaner.enable=false` |

---

## Structure du projet

```text
.
├── compose.yml                    # ZooKeeper + broker Kafka (Docker)
├── commands.txt                   # Commandes Kafka (local et Docker)
├── captures/                      # Captures d'écran de démonstration
├── pom.xml
└── src/main/
    ├── java/hakim/ma/kafkaspringcloudstream/
    │   ├── controllers/           # PageEventController : /publish, /analytics
    │   ├── events/                # PageEvent (record)
    │   ├── handlers/              # PageEventHandler : consumer, suppliers, Kafka Streams
    │   └── KafkaSpringCloudStreamApplication.java
    └── resources/
        ├── application.properties # Bindings des fonctions vers les topics
        └── static/index.html      # Tableau de bord temps réel
```

---

## Auteur

**Ilyass Hakim** · [GitHub](https://github.com/Ilyass-Hakim)
