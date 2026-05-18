const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const { randomUUID } = require('crypto');
const db = require('./database');
const { Kafka } = require('kafkajs');

// Charger le proto
const packageDef = protoLoader.loadSync(
  path.join(__dirname, '../proto/appointment.proto'),
  { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
);
const appointmentProto = grpc.loadPackageDefinition(packageDef).appointment;

// Kafka producer
const kafka = new Kafka({ clientId: 'appointment-service', brokers: ['localhost:9092'] });
const producer = kafka.producer();
producer.connect().then(() => console.log('Kafka producer connecté ✅'));

// Helpers DB
function dbRun(sql, params) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function (err) {
      if (err) reject(err);
      else resolve(this);
    });
  });
}
function dbGet(sql, params) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) reject(err);
      else resolve(row);
    });
  });
}
function dbAll(sql, params) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) reject(err);
      else resolve(rows);
    });
  });
}

// Implémentation des méthodes gRPC
const appointmentService = {
  GetAppointment: async (call, callback) => {
    try {
      const row = await dbGet('SELECT * FROM appointments WHERE id = ?', [call.request.id]);
      if (!row) return callback({ code: grpc.status.NOT_FOUND, message: 'Rendez-vous non trouvé' });
      callback(null, { appointment: row });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  GetAllAppointments: async (call, callback) => {
    try {
      const rows = await dbAll('SELECT * FROM appointments', []);
      callback(null, { appointments: rows });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  CreateAppointment: async (call, callback) => {
    try {
      const { patientId, medecin, date, heure, motif } = call.request;
      const id = randomUUID();
      const statut = 'planifie';

      await dbRun(
        'INSERT INTO appointments (id, patientId, medecin, date, heure, motif, statut) VALUES (?, ?, ?, ?, ?, ?, ?)',
        [id, patientId, medecin, date, heure, motif, statut]
      );

      const appointment = { id, patientId, medecin, date, heure, motif, statut };

      // Publier événement Kafka
      await producer.send({
        topic: 'appointment-created',
        messages: [{ key: id, value: JSON.stringify(appointment) }],
      });
      console.log('Événement Kafka envoyé : appointment-created');

      callback(null, { appointment });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  UpdateAppointment: async (call, callback) => {
    try {
      const { id, statut } = call.request;
      await dbRun('UPDATE appointments SET statut=? WHERE id=?', [statut, id]);
      const appointment = await dbGet('SELECT * FROM appointments WHERE id = ?', [id]);
      callback(null, { appointment });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  DeleteAppointment: async (call, callback) => {
    try {
      await dbRun('DELETE FROM appointments WHERE id = ?', [call.request.id]);
      callback(null, { success: true });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },
};

// Démarrer le serveur gRPC
const server = new grpc.Server();
server.addService(appointmentProto.AppointmentService.service, appointmentService);
server.bindAsync(
  '0.0.0.0:50052',
  grpc.ServerCredentials.createInsecure(),
  (err, port) => {
    if (err) { console.error(err); return; }
    console.log(`Appointment Service gRPC démarré sur le port ${port} ✅`);
  }
);