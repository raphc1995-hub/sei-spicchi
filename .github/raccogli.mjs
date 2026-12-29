// Raccoglie i conteggi anonimi del gioco dal broker MQTT e li conserva nella cartella indicata (ramo «dati»).
// uso: node raccogli.mjs <cartella>
import mqtt from 'mqtt';
import fs from 'node:fs';
import path from 'node:path';
const dir = process.argv[2], T = 'seispicchi/v3/conti/', NOMI = { geo: 'Geografia', sto: 'Storia', sci: 'Scienza e natura', spe: 'Spettacolo', spo: 'Sport e tempo libero', art: 'Arte e letteratura' };
const int = x => Number.isInteger(x) && x >= 0 && x < 1e6;
// chiunque puo' scrivere sul broker: si tengono solo numeri nella forma attesa
function pulisci(testo) {
  let m; try { m = JSON.parse(testo); } catch { return null; }
  if (!m || m.v !== 1 || !m.c || typeof m.c !== 'object') return null;
  const c = {};
  for (const k in NOMI) {
    const x = m.c[k]; if (!x) continue;
    if (!int(x.sc) || !int(x.off) || x.sc > x.off || !x.l || typeof x.l !== 'object') return null;
    c[k] = { sc: x.sc, off: x.off, l: {} };
    for (const l of [1, 2, 3]) { const v = x.l[l]; if (!v) continue; if (!Array.isArray(v) || !int(v[0]) || !int(v[1]) || v[0] > v[1]) return null; c[k].l[l] = [v[0], v[1]]; }
  }
  return c;
}
const fatte = c => Object.values(c).reduce((s, x) => s + Object.values(x.l).reduce((a, v) => a + v[1], 0), 0);
const cl = mqtt.connect('wss://broker.hivemq.com:8884/mqtt', { protocolVersion: 5, connectTimeout: 15000, reconnectPeriod: 3000 });
const arrivati = {};
cl.on('error', () => { });
cl.on('message', (t, d) => { const id = t.slice(T.length); if (/^[A-Za-z0-9]{12}$/.test(id) && d.length < 4000 && Object.keys(arrivati).length < 1000) { const c = pulisci(d.toString()); if (c) arrivati[id] = c; } });
await new Promise((si, no) => { cl.on('connect', () => cl.subscribe(T + '+', { qos: 1 }, e => e ? no(e) : si())); setTimeout(() => no(new Error('broker non raggiungibile')), 45000); });
await new Promise(r => setTimeout(r, 8000)); cl.end(true);
const tel = path.join(dir, 'telefoni'); fs.mkdirSync(tel, { recursive: true });
for (const [id, c] of Object.entries(arrivati)) {
  const f = path.join(tel, id + '.json'), prima = fs.existsSync(f) ? JSON.parse(fs.readFileSync(f, 'utf8')) : null;
  if (!prima || fatte(c) > fatte(prima)) fs.writeFileSync(f, JSON.stringify(c, null, 1) + '\n');
}
const tot = {}; let telefoni = 0;
for (const f of fs.readdirSync(tel)) {
  telefoni++; const c = JSON.parse(fs.readFileSync(path.join(tel, f), 'utf8'));
  for (const k in c) { const x = tot[k] = tot[k] || { sc: 0, off: 0, l: { 1: [0, 0], 2: [0, 0], 3: [0, 0] } }; x.sc += c[k].sc; x.off += c[k].off; for (const l in c[k].l) { x.l[l][0] += c[k].l[l][0]; x.l[l][1] += c[k].l[l][1]; } }
}
const pc = (a, b) => b ? Math.round(100 * a / b) + '%' : '-', righe = Object.entries(tot).sort((a, b) => b[1].sc / (b[1].off || 1) - a[1].sc / (a[1].off || 1)).map(([k, x]) => {
  const v = Object.values(x.l), g = v.reduce((s, y) => s + y[0], 0), n = v.reduce((s, y) => s + y[1], 0);
  return `| ${NOMI[k]} | ${pc(x.sc, x.off)} (${x.sc} su ${x.off}) | ${n} | ${pc(g, n)} | ${[1, 2, 3].map(l => pc(...x.l[l]) + ' di ' + x.l[l][1]).join(' | ')} |`;
});
fs.writeFileSync(path.join(dir, 'README.md'), `# Spicchiamma: conteggi delle partite\n\nDati anonimi da ${telefoni} telefoni che hanno ospitato. «Scelta» = quante volte la categoria e' stata presa quando se ne potevano scegliere almeno due.\n\n| Categoria | Scelta | Domande | Giuste | Facili | Medie | Difficili |\n|---|---|---|---|---|---|---|\n${righe.join('\n')}\n`);
console.log('telefoni', telefoni, 'arrivati ora', Object.keys(arrivati).length);
process.exit(0);
