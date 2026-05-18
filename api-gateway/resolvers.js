const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const path = require('path');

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

const patientClient = new patientProto.PatientService(
  'localhost:50051', grpc.credentials.createInsecure()
);
const appointmentClient = new appointmentProto.AppointmentService(
  'localhost:50052', grpc.credentials.createInsecure()
);
const notificationClient = new notificationProto.NotificationService(
  'localhost:50053', grpc.credentials.createInsecure()
);

function grpcCall(client, method, request) {
  return new Promise((resolve, reject) => {
    client[method](request, (err, response) => {
      if (err) reject(err);
      else resolve(response);
    });
  });
}

const resolvers = {
  Query: {
    patient: async (_, { id }) => {
      const res = await grpcCall(patientClient, 'GetPatient', { id });
      return res.patient;
    },
    patients: async () => {
      const res = await grpcCall(patientClient, 'GetAllPatients', {});
      return res.patients;
    },
    appointment: async (_, { id }) => {
      const res = await grpcCall(appointmentClient, 'GetAppointment', { id });
      return res.appointment;
    },
    appointments: async () => {
      const res = await grpcCall(appointmentClient, 'GetAllAppointments', {});
      return res.appointments;
    },
    notifications: async (_, { patientId }) => {
      const res = await grpcCall(notificationClient, 'GetNotifications', { patientId });
      return res.notifications;
    },
  },
  Mutation: {
    createPatient: async (_, args) => {
      const res = await grpcCall(patientClient, 'CreatePatient', args);
      return res.patient;
    },
    updatePatient: async (_, args) => {
      const res = await grpcCall(patientClient, 'UpdatePatient', args);
      return res.patient;
    },
    deletePatient: async (_, { id }) => {
      const res = await grpcCall(patientClient, 'DeletePatient', { id });
      return res.success;
    },
    createAppointment: async (_, args) => {
      const res = await grpcCall(appointmentClient, 'CreateAppointment', args);
      return res.appointment;
    },
    updateAppointment: async (_, args) => {
      const res = await grpcCall(appointmentClient, 'UpdateAppointment', args);
      return res.appointment;
    },
    deleteAppointment: async (_, { id }) => {
      const res = await grpcCall(appointmentClient, 'DeleteAppointment', { id });
      return res.success;
    },
  },
};

module.exports = resolvers;