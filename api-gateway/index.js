const express = require('express');
const cors = require('cors');
const { ApolloServer } = require('@apollo/server');
const { expressMiddleware } = require('@as-integrations/express4');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');
const fs = require('fs');
const resolvers = require('./resolvers');

const app = express();
app.use(cors());
app.use(express.json());

const PROTO_DIR = path.join(__dirname, '../proto');
const opts = { keepCase: true, longs: String, enums: String, defaults: true, oneofs: true };

const patientProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(PROTO_DIR, 'patient.proto'), opts)
).patient;
const appointmentProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(PROTO_DIR, 'appointment.proto'), opts)
).appointment;
const notificationProto = grpc.loadPackageDefinition(
  protoLoader.loadSync(path.join(PROTO_DIR, 'notification.proto'), opts)
).notification;

const patientClient = new patientProto.PatientService('localhost:50051', grpc.credentials.createInsecure());
const appointmentClient = new appointmentProto.AppointmentService('localhost:50052', grpc.credentials.createInsecure());
const notificationClient = new notificationProto.NotificationService('localhost:50053', grpc.credentials.createInsecure());

function grpcCall(client, method, request) {
  return new Promise((resolve, reject) => {
    client[method](request, (err, response) => {
      if (err) reject(err);
      else resolve(response);
    });
  });
}

// ── REST : Patients ───────────────────────────────────────────────────────
app.get('/patients', async (req, res) => {
  try {
    const result = await grpcCall(patientClient, 'GetAllPatients', {});
    res.json(result.patients);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/patients/:id', async (req, res) => {
  try {
    const result = await grpcCall(patientClient, 'GetPatient', { id: req.params.id });
    res.json(result.patient);
  } catch (err) { res.status(404).json({ error: err.message }); }
});

app.post('/patients', async (req, res) => {
  try {
    const result = await grpcCall(patientClient, 'CreatePatient', req.body);
    res.status(201).json(result.patient);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.put('/patients/:id', async (req, res) => {
  try {
    const result = await grpcCall(patientClient, 'UpdatePatient', { id: req.params.id, ...req.body });
    res.json(result.patient);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.delete('/patients/:id', async (req, res) => {
  try {
    await grpcCall(patientClient, 'DeletePatient', { id: req.params.id });
    res.json({ message: 'Patient supprimé ✅' });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ── REST : Appointments ───────────────────────────────────────────────────
app.get('/appointments', async (req, res) => {
  try {
    const result = await grpcCall(appointmentClient, 'GetAllAppointments', {});
    res.json(result.appointments);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/appointments/:id', async (req, res) => {
  try {
    const result = await grpcCall(appointmentClient, 'GetAppointment', { id: req.params.id });
    res.json(result.appointment);
  } catch (err) { res.status(404).json({ error: err.message }); }
});

app.post('/appointments', async (req, res) => {
  try {
    const result = await grpcCall(appointmentClient, 'CreateAppointment', req.body);
    res.status(201).json(result.appointment);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.put('/appointments/:id', async (req, res) => {
  try {
    const result = await grpcCall(appointmentClient, 'UpdateAppointment', { id: req.params.id, ...req.body });
    res.json(result.appointment);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.delete('/appointments/:id', async (req, res) => {
  try {
    await grpcCall(appointmentClient, 'DeleteAppointment', { id: req.params.id });
    res.json({ message: 'Rendez-vous supprimé ✅' });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ── REST : Notifications ──────────────────────────────────────────────────
app.get('/notifications/:patientId', async (req, res) => {
  try {
    const result = await grpcCall(notificationClient, 'GetNotifications', { patientId: req.params.patientId });
    res.json(result.notifications);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ── GraphQL ───────────────────────────────────────────────────────────────
const typeDefs = fs.readFileSync(path.join(__dirname, 'schema.gql'), 'utf8');
const apolloServer = new ApolloServer({ typeDefs, resolvers });

apolloServer.start().then(() => {
  app.use('/graphql', expressMiddleware(apolloServer));
  console.log('GraphQL disponible sur http://localhost:3000/graphql ✅');
});

// ── Démarrage ─────────────────────────────────────────────────────────────
app.listen(3000, () => {
  console.log('API Gateway démarrée sur http://localhost:3000 ✅');
});