const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const db = new sqlite3.Database(
  path.join(__dirname, 'appointments.sqlite'),
  (err) => {
    if (err) console.error(err.message);
    else console.log('Appointment DB connectée ✅');
  }
);

db.run(`CREATE TABLE IF NOT EXISTS appointments (
  id TEXT PRIMARY KEY,
  patientId TEXT NOT NULL,
  medecin TEXT NOT NULL,
  date TEXT NOT NULL,
  heure TEXT NOT NULL,
  motif TEXT,
  statut TEXT DEFAULT 'planifie'
)`);

module.exports = db;