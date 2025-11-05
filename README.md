# TP4 - Kafka Streams : Traitement de Messages Texte

# Exercice 2 : Traitement de Messages Texte avec Kafka Streams

## Configuration Initiale

### 📦 Fichier pom.xml

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="[http://maven.apache.org/POM/4.0.0](http://maven.apache.org/POM/4.0.0)"
         xmlns:xsi="[http://www.w3.org/2001/XMLSchema-instance](http://www.w3.org/2001/XMLSchema-instance)"
         xsi:schemaLocation="[http://maven.apache.org/POM/4.0.0](http://maven.apache.org/POM/4.0.0) [http://maven.apache.org/xsd/maven-4.0.0.xsd](http://maven.apache.org/xsd/maven-4.0.0.xsd)">
    <modelVersion>4.0.0</modelVersion>

    <groupId>ma.enset</groupId>
    <artifactId>Tp4KafkaStreams</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.source>21</maven.compiler.source>
        <[maven.compiler.target](http://maven.compiler.target)>21</[maven.compiler.target](http://maven.compiler.target)>
        <[project.build](http://project.build).sourceEncoding>UTF-8</[project.build](http://project.build).sourceEncoding>
        <kafka.version>3.8.0</kafka.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-streams</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
            <version>2.0.9</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-simple</artifactId>
            <version>2.0.9</version>
        </dependency>
    </dependencies>
</project>
```

### 🐳 Fichier docker-compose.yml

```yaml
services:
  broker:
    image: apache/kafka:latest
    container_name: broker
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://[localhost:9092](http://localhost:9092)
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@broker:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_NUM_PARTITIONS: 3
    volumes:
      - kafka-data:/var/lib/kafka/data

volumes:
  kafka-data:
```

**Démarrage :**

```bash
docker-compose up -d
```

---

## Question 1 : Créer les topics

**Objectif :** Créer les topics `text-input`, `text-clean` et `text-dead-letter`

**Commandes exécutées :**

```bash
# Entrer dans le container
docker exec -it broker bash
cd /opt/kafka/bin/

# Créer text-input
./[kafka-topics.sh](http://kafka-topics.sh) --create \
  --topic text-input \
  --bootstrap-server [localhost:9092](http://localhost:9092) \
  --partitions 3 \
  --replication-factor 1

# Créer text-clean
./[kafka-topics.sh](http://kafka-topics.sh) --create \
  --topic text-clean \
  --bootstrap-server [localhost:9092](http://localhost:9092) \
  --partitions 3 \
  --replication-factor 1

# Créer text-dead-letter
./[kafka-topics.sh](http://kafka-topics.sh) --create \
  --topic text-dead-letter \
  --bootstrap-server [localhost:9092](http://localhost:9092) \
  --partitions 3 \
  --replication-factor 1

# Vérifier
./[kafka-topics.sh](http://kafka-topics.sh) --list --bootstrap-server [localhost:9092](http://localhost:9092)
```

**📸 Capture d'écran :**

![image.png](../Tp4KafkaStreams/imgs/image.png)

---

## Question 2 : Lire les messages du topic text-input

**Objectif :** Lire les messages depuis `text-input`

**Code :**

```java
KStream<String, String> inputStream = [builder.stream](http://builder.stream)("text-input");
```

---

## Question 3 : Effectuer les traitements

**Objectif :** Nettoyer les messages (trim, espaces multiples, majuscules)

**Code :**

```java
private static String cleanText(String text) {
    if (text == null) return "";
    return text.trim()                    // Supprimer espaces avant/après
               .replaceAll("\\s+", " ")   // Remplacer espaces multiples
               .toUpperCase();             // Convertir en majuscules
}

// Application du traitement
KStream<String, String> cleanedStream = inputStream.mapValues(TextProcessorApp::cleanText);
```

---

## Question 4 : Filtrer les messages

**Objectif :** Rejeter les messages invalides

**Règles de validation :**

- ❌ Messages vides ou blancs
- ❌ Messages contenant HACK, SPAM, XXX
- ❌ Messages > 100 caractères

**Code :**

```java
private static final Set<String> FORBIDDEN_WORDS = Set.of("HACK", "SPAM", "XXX");
private static final int MAX_LENGTH = 100;

private static boolean isValid(String text) {
    if (text == null || text.isBlank()) return false;
    if (text.length() > MAX_LENGTH) return false;
    
    for (String forbidden : FORBIDDEN_WORDS) {
        if (text.contains(forbidden)) return false;
    }
    
    return true;
}
```

---

## Question 5 : Routage des messages

**Objectif :** Router les messages valides vers `text-clean` et les invalides vers `text-dead-letter`

**Code :**

```java
// Split en 2 branches
KStream<String, String>[] branches = cleanedStream.branch(
    (key, value) -> isValid(value),     // Branch 0 : valides
    (key, value) -> true                 // Branch 1 : invalides
);

// Router les valides vers text-clean
branches[0].to("text-clean");

// Router les invalides vers text-dead-letter
branches[1].to("text-dead-letter");
```

---

## Question 6 : Tester l'application

**Objectif :** Envoyer des messages valides et invalides et vérifier le routage

### Code complet des classes

[**KafkaConfig.java](http://KafkaConfig.java) :**

```java
package ma.enset.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import [java.util.Properties](http://java.util.Properties);

public class KafkaConfig {
    public static Properties getConfig() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "text-processor-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "[localhost:9092](http://localhost:9092)");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        return props;
    }
}
```

[**TextProcessorApp.java](http://TextProcessorApp.java) :**

```java
package ma.enset;

import ma.enset.config.KafkaConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import java.util.Set;

public class TextProcessorApp {

    private static final Set<String> FORBIDDEN_WORDS = Set.of("HACK", "SPAM", "XXX");
    private static final int MAX_LENGTH = 100;

    public static void main(String[] args) {
        StreamsBuilder builder = new StreamsBuilder();
        
        // Q2 : Lire depuis text-input
        KStream<String, String> inputStream = [builder.stream](http://builder.stream)("text-input");
        
        // Q3 : Nettoyer les messages
        KStream<String, String> cleanedStream = inputStream.mapValues(TextProcessorApp::cleanText);
        
        // Q4 + Q5 : Filtrer et router
        KStream<String, String>[] branches = cleanedStream.branch(
            (key, value) -> isValid(value),
            (key, value) -> true
        );
        
        branches[0].to("text-clean");
        branches[1].to("text-dead-letter");
        
        KafkaStreams streams = new KafkaStreams([builder.build](http://builder.build)(), KafkaConfig.getConfig());
        streams.start();
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        
        System.out.println("✅ Text Processor App is running...");
    }

    private static String cleanText(String text) {
        if (text == null) return "";
        return text.trim().replaceAll("\\s+", " ").toUpperCase();
    }

    private static boolean isValid(String text) {
        if (text == null || text.isBlank()) return false;
        if (text.length() > MAX_LENGTH) return false;
        for (String forbidden : FORBIDDEN_WORDS) {
            if (text.contains(forbidden)) return false;
        }
        return true;
    }
}
```

### Configuration des logs

[**simplelogger.properties](http://simplelogger.properties) :**

```
org.slf4j.simpleLogger.defaultLogLevel=warn
org.slf4j.simpleLogger.showDateTime=true
org.slf4j.simpleLogger.dateTimeFormat=yyyy-MM-dd HH:mm:ss
[org.slf4j.simpleLogger.log.org](http://org.slf4j.simpleLogger.log.org).apache.kafka=warn
```

### Commandes de test

**Producer :**

```bash
docker exec -it broker bash
cd /opt/kafka/bin
./[kafka-console-producer.sh](http://kafka-console-producer.sh) --topic text-input --bootstrap-server [localhost:9092](http://localhost:9092)
```

**Consumer text-clean (Terminal 2) :**

```bash
./[kafka-console-consumer.sh](http://kafka-console-consumer.sh) --topic text-clean --bootstrap-server [localhost:9092](http://localhost:9092) --from-beginning
```

**Consumer text-dead-letter (Terminal 3) :**

```bash
./[kafka-console-consumer.sh](http://kafka-console-consumer.sh) --topic text-dead-letter --bootstrap-server [localhost:9092](http://localhost:9092) --from-beginning
```

**Messages envoyés :**

```
Bonjour tout le monde
   message   avec    espaces   multiples   
HACK le système
Ceci est un message SPAM
Message XXX interdit
Voici un message valide et propre
                                    
a
Ce message est trop long et dépasse la limite de 100 caractères imposée par les règles
Message court OK
```

### 📸 Captures d'écran des tests

![image.png](../Tp4KafkaStreams/imgs/image%20(1).png)

![image.png](../Tp4KafkaStreams/imgs/image%20(2).png)