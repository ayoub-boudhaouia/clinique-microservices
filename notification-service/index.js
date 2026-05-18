const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const { Kafka } = require('kafkajs');
const { createRxDatabase } = require('rxdb');
const { getRxStorageMemory } = require('rxdb/plugins/storage-memory');
const { createHash } = require('crypto');

// ── RxDB setup ────────────────────────────────────────────────────────────
const notificationSchema = {
  title: 'notification schema',
  version: 0,
  primaryKey: 'id',
  type: 'object',
  properties: {
    id:        { type: 'string', maxLength: 100 },
    patientId: { type: 'string', maxLength: 100 },
    message:   { type: 'string', maxLength: 500 },
    type:      { type: 'string', maxLength: 50 },
    createdAt: { type: 'string', maxLength: 50 },
  },
  required: ['id', 'patientId', 'message', 'type', 'createdAt'],
};

async function hashFunction(input) {
  if (!Buffer.isBuffer(input)) input = Buffer.from(String(input));
  return createHash('sha256').update(input).digest('hex');
}

let notificationsCollection;

async function initDB() {
  const db = await createRxDatabase({
    name: 'notifications-db',
    storage: getRxStorageMemory(),
    hashFunction,
    multiInstance: false,
  });
  await db.addCollections({ notifications: { schema: notificationSchema } });
  notificationsCollection = db.notifications;
  console.log('Notification DB (RxDB) connectée ✅');
}

// ── Kafka Consumer ────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: ['localhost:9092'],
});
const consumer = kafka.consumer({ groupId: 'notification-group' });

async function startKafkaConsumer() {
  await consumer.connect();
  console.log('Kafka consumer connecté ✅');

  await consumer.subscribe({ topic: 'patient-created', fromBeginning: false });
  await consumer.subscribe({ topic: 'appointment-created', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const data = JSON.parse(message.value.toString());
      let notif;

      if (topic === 'patient-created') {
        notif = {
          id: `notif-${Date.now()}-${Math.random().toString(36).slice(2)}`,
          patientId: data.id,
          message: `Bienvenue ${data.prenom} ${data.nom} ! Votre dossier a été créé.`,
          type: 'patient-created',
          createdAt: new Date().toISOString(),
        };
      } else if (topic === 'appointment-created') {
        notif = {
          id: `notif-${Date.now()}-${Math.random().toString(36).slice(2)}`,
          patientId: data.patientId,
          message: `Votre rendez-vous avec Dr. ${data.medecin} le ${data.date} à ${data.heure} est confirmé.`,
          type: 'appointment-created',
          createdAt: new Date().toISOString(),
        };
      }

      if (notif) {
        await notificationsCollection.insert(notif);
        console.log(`✅ Notification créée : ${notif.message}`);
      }
    },
  });
}

// ── gRPC Server ───────────────────────────────────────────────────────────
const packageDef = protoLoader.loadSync(
  path.join(__dirname, '../proto/notification.proto'),
  { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
);
const notificationProto = grpc.loadPackageDefinition(packageDef).notification;

const notificationService = {
  GetNotifications: async (call, callback) => {
    try {
      const docs = await notificationsCollection.find({
        selector: { patientId: call.request.patientId },
      }).exec();
      const notifications = docs.map(d => d.toJSON());
      callback(null, { notifications });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },
};

// ── Démarrage ─────────────────────────────────────────────────────────────
async function main() {
  await initDB();
  await startKafkaConsumer();

  const server = new grpc.Server();
  server.addService(notificationProto.NotificationService.service, notificationService);
  server.bindAsync(
    '0.0.0.0:50053',
    grpc.ServerCredentials.createInsecure(),
    (err, port) => {
      if (err) { console.error(err); return; }
      console.log(`Notification Service gRPC démarré sur le port ${port} ✅`);
    }
  );
}

main().catch(console.error);