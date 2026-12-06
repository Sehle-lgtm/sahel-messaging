# Boutique Sahel : Messagerie et asynchronisme (Jakarta Messaging + Kafka)

مشروع الديمو للعرض رقم 3. يعمل على **WildFly** (الإصدار 27 أو أحدث، Jakarta EE 10).

## ماذا يفعل المشروع؟

عند إرسال `POST /api/commandes`، تُسجَّل الطلبية ثم يُنشر الحدث `OrderPlaced` في ثلاثة أماكن:

| أين | النوع | من يستقبل | ماذا يُثبت |
|---|---|---|---|
| `SahelOrderPlaced` | **Topic (Sujet)** | `StockMDB` و `NotificationMDB` | كل مشترك يأخذ **نسخة** |
| `SahelFacturation` | **Queue (File)** | `FacturationMDB` | مستهلك **واحد فقط** يعالج كل رسالة |
| `sahel.orders` | **Kafka** | `kafka-consumer` | الرسائل **محفوظة** ويمكن إعادة قراءتها |

```
sahel-messaging/
├── sahel-app/        ← تطبيق WAR لـ WildFly (REST + JMS + منتِج Kafka)
├── kafka-consumer/   ← برنامج Java مستقل يقرأ من Kafka
├── compose.yaml      ← لتشغيل Kafka عبر Docker
└── bruno/            ← طلبات جاهزة لبرنامج Bruno
```

---

## ما يجب تثبيته

- **JDK 17** أو أحدث، و **Maven**
- **WildFly** (حمّله من wildfly.org وفُكّ الضغط)
- **Docker Desktop**، وهو مطلوب لـ Kafka فقط
- **Bruno**

---

## التشغيل خطوة بخطوة

### 1) البناء

```bash
cd sahel-messaging
mvn clean package
```

ينتج ملفان: `sahel-app/target/sahel.war` و `kafka-consumer/target/kafka-consumer.jar`

### 2) تشغيل Kafka

```bash
docker compose up -d
```

### 3) تشغيل WildFly بملف التهيئة **full** (مهم جداً)

ملف التهيئة العادي لا يحتوي على JMS، لذلك يجب تشغيل `standalone-full.xml`:

```bash
# Linux / Mac
$WILDFLY_HOME/bin/standalone.sh -c standalone-full.xml
# Windows
%WILDFLY_HOME%\bin\standalone.bat -c standalone-full.xml
```

### 4) نشر التطبيق

انسخ `sahel-app/target/sahel.war` إلى مجلد `$WILDFLY_HOME/standalone/deployments/`

### 5) تشغيل مستهلك Kafka (في نافذة Terminal جديدة)

```bash
java -jar kafka-consumer/target/kafka-consumer.jar service-analytique
```

### 6) إرسال طلبية

في Bruno: **Open Collection**، ثم اختر مجلد `bruno/`، ثم شغّل **"1 - Passer une commande"**.

أو من سطر الأوامر:

```bash
curl -X POST http://localhost:8080/sahel/api/commandes \
  -H "Content-Type: application/json" \
  -d '{"client":"Aminata","lignes":[{"produit":"Thé vert","quantite":2,"prixUnitaire":150}]}'
```

---

## ما ستراه في console الخاصة بـ WildFly

```
>>> [COMMANDE] CMD-3F2A91BC enregistrée pour Aminata (total 2800 MRU)
    [JMS] OrderPlaced CMD-3F2A91BC publié sur le SUJET OrderPlacedTopic
    [JMS] OrderPlaced CMD-3F2A91BC envoyé dans la FILE FacturationQueue
<<< [STOCK] CMD-3F2A91BC : stock de 'Thé vert' -2
<<< [NOTIFICATION] CMD-3F2A91BC : e-mail de confirmation envoyé à Aminata (essai 1)
<<< [FACTURATION] CMD-3F2A91BC : facture de 2800 MRU générée par Thread-xx
    [KAFKA] OrderPlaced CMD-3F2A91BC écrit dans sahel.orders partition=1 offset=0
```

ردّ Bruno هو **202 Accepted**، ويصل **فوراً** دون انتظار المعالجة.

---

## سيناريو الديمو في العرض (3 دقائق)

| الدقيقة | ماذا تفعل | ماذا تقول |
|---|---|---|
| 0:00 | أرسل الطلب 1 | « La réponse 202 arrive tout de suite : le client n'attend pas. » |
| 0:30 | أشِر إلى STOCK و NOTIFICATION | « Sujet : les deux abonnés reçoivent le même événement. » |
| 0:50 | أشِر إلى FACTURATION | « File : un seul consommateur traite chaque message. » |
| 1:10 | أرسل الطلب 2 (`PANNE`) | « Le service e-mail tombe en panne… » |
| 1:30 | أشِر إلى "essai 2" | « …le serveur relivre le message : garantie *au moins une fois*. » |
| 2:00 | شغّل مستهلكاً **جديداً**: `java -jar … service-fidelite` | « Nouveau service : Kafka lui rejoue tout l'historique depuis l'offset 0. » |

**مهم:** سجّل فيديو لهذا السيناريو مسبقاً كنسخة احتياطية.

### تجارب إضافية على Kafka (لأسئلة الأستاذ)

- **نافذتان بنفس الـ groupe:** `… service-analytique` مرتين، فتتوزّع الـ partitions بينهما وكأنها **File**.
- **نافذتان بـ groupe مختلف:** تأخذ كل واحدة كل الرسائل، وكأنها **Sujet**.
- **بديل بدون Java**، من داخل الحاوية:
  ```bash
  docker exec -it sahel-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic sahel.orders --from-beginning
  ```

---

## أين الكود المهم؟ (لتشرحه في الشرائح)

| الملف | الفكرة |
|---|---|
| `CommandeService.java` | المنتِج: يسجّل الطلبية ثم **ينشر** الحدث، ولا يعرف المستهلكين |
| `Destinations.java` | `@JMSDestinationDefinition`: إنشاء الـ Topic والـ Queue من الكود |
| `JmsPublisher.java` | `JMSContext` و `createProducer().send(...)` |
| `StockMDB.java` | `@MessageDriven` على Topic، مع **idempotence** (تجاهل الرسائل المكرّرة) |
| `NotificationMDB.java` | محاكاة عطل، ثم **إعادة التسليم** (`JMSXDeliveryCount`) |
| `FacturationMDB.java` | `@MessageDriven` على Queue |
| `KafkaPublisher.java` | `acks=all`، و `enable.idempotence`، والمفتاح `orderId` الذي يحدّد الـ partition |
| `ConsommateurKafka.java` | `group.id`، و `auto.offset.reset=earliest`، و `commitSync()` |

### لربطه بمشروعكم Boutique Sahel الحقيقي

انسخ مجلد `messaging/` وملف `OrderPlaced.java` إلى مشروعكم. بعد ذلك، في الـ service الذي يعمل `em.persist(commande)`، أضف السطر `jms.publierSurSujet(evt);` بعد الحفظ.

---

## حلّ المشاكل

| المشكلة | الحل |
|---|---|
| خطأ عند النشر يذكر `JMSContext` أو `messaging` أو `MDB` | شغّلت WildFly بدون `-c standalone-full.xml` |
| `[KAFKA] Indisponible` أو `Échec d'envoi` | Kafka لا يعمل: نفّذ `docker compose up -d`، وانتظر 10 ثوانٍ |
| رسالة ERROR طويلة عند تجربة `PANNE` | **هذا طبيعي**، فهو الاستثناء المقصود الذي يسبّب إعادة التسليم |
| المنفذ 9092 مشغول | أوقف أي Kafka آخر يعمل على جهازك |

**إيقاف كل شيء:** اضغط Ctrl+C في WildFly، ثم نفّذ `docker compose down`.
