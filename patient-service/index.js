const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const { randomUUID } = require('crypto');
const db = require('./database');
const { Kafka } = require('kafkajs');

// Charger le proto
const packageDef = protoLoader.loadSync(
  path.join(__dirname, '../proto/patient.proto'),
  { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true }
);
const patientProto = grpc.loadPackageDefinition(packageDef).patient;

// Kafka producer
const kafka = new Kafka({ clientId: 'patient-service', brokers: ['localhost:9092'] });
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
const patientService = {
  GetPatient: async (call, callback) => {
    try {
      const row = await dbGet('SELECT * FROM patients WHERE id = ?', [call.request.id]);
      if (!row) return callback({ code: grpc.status.NOT_FOUND, message: 'Patient non trouvé' });
      callback(null, { patient: row });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  GetAllPatients: async (call, callback) => {
    try {
      const rows = await dbAll('SELECT * FROM patients', []);
      callback(null, { patients: rows });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  CreatePatient: async (call, callback) => {
    try {
      const { nom, prenom, email, telephone, dateNaissance } = call.request;
      const id = randomUUID();
      await dbRun(
        'INSERT INTO patients (id, nom, prenom, email, telephone, dateNaissance) VALUES (?, ?, ?, ?, ?, ?)',
        [id, nom, prenom, email, telephone, dateNaissance]
      );
      const patient = { id, nom, prenom, email, telephone, dateNaissance };

      // Publier événement Kafka
      await producer.send({
        topic: 'patient-created',
        messages: [{ key: id, value: JSON.stringify(patient) }],
      });
      console.log('Événement Kafka envoyé : patient-created');

      callback(null, { patient });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  UpdatePatient: async (call, callback) => {
    try {
      const { id, nom, prenom, email, telephone } = call.request;
      await dbRun(
        'UPDATE patients SET nom=?, prenom=?, email=?, telephone=? WHERE id=?',
        [nom, prenom, email, telephone, id]
      );
      const patient = await dbGet('SELECT * FROM patients WHERE id = ?', [id]);
      callback(null, { patient });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },

  DeletePatient: async (call, callback) => {
    try {
      await dbRun('DELETE FROM patients WHERE id = ?', [call.request.id]);
      callback(null, { success: true });
    } catch (err) {
      callback({ code: grpc.status.INTERNAL, message: err.message });
    }
  },
};

// Démarrer le serveur gRPC
const server = new grpc.Server();
server.addService(patientProto.PatientService.service, patientService);
server.bindAsync(
  '0.0.0.0:50051',
  grpc.ServerCredentials.createInsecure(),
  (err, port) => {
    if (err) { console.error(err); return; }
    console.log(`Patient Service gRPC démarré sur le port ${port} ✅`);
  }
);