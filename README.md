# Clinique Microservices

Système de gestion de clinique basé sur une architecture microservices.

## Architecture

- **API Gateway** (port 3000) — REST + GraphQL
- **Patient Service** (port 50051) — gRPC + SQLite3
- **Appointment Service** (port 50052) — gRPC + SQLite3
- **Notification Service** (port 50053) — gRPC + RxDB + Kafka

## Technologies

| Composant | Technologie |
|---|---|
| Serveur HTTP | Node.js, Express |
| API Gateway | REST + GraphQL (Apollo) |
| Communication | gRPC + Protobuf |
| Messaging | Apache Kafka 4.2 (KRaft) |
| Base SQL | SQLite3 |
| Base NoSQL | RxDB |

## Installation

### 1. Prérequis
- Node.js v20+
- Java 17+
- Kafka 4.2

### 2. Installer les dépendances
```bash
cd api-gateway && npm install
cd ../patient-service && npm install
cd ../appointment-service && npm install
cd ../notification-service && npm install
```

### 3. Démarrer Kafka
```bash
cd kafka_2.13-4.2.0
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### 4. Créer les topics Kafka
```bash
kafka-topics.bat --create --topic patient-created --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.bat --create --topic appointment-created --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
```

### 5. Démarrer les services (dans l'ordre)
```bash
node patient-service/index.js
node appointment-service/index.js
node notification-service/index.js
node api-gateway/index.js
```

## Endpoints REST

| Méthode | Endpoint | Description |
|---|---|---|
| GET | /patients | Liste tous les patients |
| GET | /patients/:id | Récupère un patient |
| POST | /patients | Crée un patient |
| PUT | /patients/:id | Modifie un patient |
| DELETE | /patients/:id | Supprime un patient |
| GET | /appointments | Liste tous les RDV |
| GET | /appointments/:id | Récupère un RDV |
| POST | /appointments | Crée un RDV |
| PUT | /appointments/:id | Modifie un RDV |
| DELETE | /appointments/:id | Supprime un RDV |
| GET | /notifications/:patientId | Notifications d'un patient |

## GraphQL

Endpoint : `http://localhost:3000/graphql`

### Queries disponibles
- `patients` — Liste tous les patients
- `patient(id)` — Un patient par ID
- `appointments` — Liste tous les RDV
- `appointment(id)` — Un RDV par ID
- `notifications(patientId)` — Notifications d'un patient

### Mutations disponibles
- `createPatient` / `updatePatient` / `deletePatient`
- `createAppointment` / `updateAppointment` / `deleteAppointment`

## Topics Kafka

| Topic | Producteur | Consommateur | Événement |
|---|---|---|---|
| patient-created | Patient Service | Notification Service | Nouveau patient créé |
| appointment-created | Appointment Service | Notification Service | Nouveau RDV créé |

## Structure du projet

```
clinique-microservices/
├── proto/
│   ├── patient.proto
│   ├── appointment.proto
│   └── notification.proto
├── api-gateway/
│   ├── index.js
│   ├── resolvers.js
│   └── schema.gql
├── patient-service/
│   ├── index.js
│   └── database.js
├── appointment-service/
│   ├── index.js
│   └── database.js
├── notification-service/
│   └── index.js
└── README.md
```