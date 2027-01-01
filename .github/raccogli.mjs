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
// per domanda: { chiave: [giuste, date] }
const TD = 'seispicchi/v3/dom/', perDom = {};
function pulisciDom(testo) {
  let m; try { m = JSON.parse(testo); } catch { return null; }
  if (!m || m.v !== 1 || !m.d || typeof m.d !== 'object' || Array.isArray(m.d)) return null;
  const d = {}; for (const [k, v] of Object.entries(m.d)) if (/^[a-z0-9]{1,7}$/.test(k) && Array.isArray(v) && int(v[0]) && int(v[1]) && v[0] <= v[1]) d[k] = [v[0], v[1]];
  return d;
}
const fatte = c => Object.values(c).reduce((s, x) => s + Object.values(x.l).reduce((a, v) => a + v[1], 0), 0);
const cl = mqtt.connect('wss://broker.hivemq.com:8884/mqtt', { protocolVersion: 5, connectTimeout: 15000, reconnectPeriod: 3000 });
const arrivati = {};
cl.on('error', () => { });
cl.on('message', (t, d) => {
  if (t.startsWith(TD)) { const [id, k] = t.slice(TD.length).split('/'); if (/^[A-Za-z0-9]{12}$/.test(id) && k in NOMI && d.length < 40000 && (perDom[id] || Object.keys(perDom).length < 1000)) { const x = pulisciDom(d.toString()); if (x) (perDom[id] = perDom[id] || {})[k] = x; } return; }
  const id = t.slice(T.length); if (/^[A-Za-z0-9]{12}$/.test(id) && d.length < 4000 && Object.keys(arrivati).length < 1000) { const c = pulisci(d.toString()); if (c) arrivati[id] = c; } });
await new Promise((si, no) => { cl.on('connect', () => cl.subscribe([T + '+', TD + '+/+'], { qos: 1 }, e => e ? no(e) : si())); setTimeout(() => no(new Error('broker non raggiungibile')), 45000); });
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
// domande: un file per telefono, si tiene il conteggio piu' alto; poi l'elenco di quelle che non tornano col livello
const dd = path.join(dir, 'domande'); fs.mkdirSync(dd, { recursive: true });
for (const [id, nuovi] of Object.entries(perDom)) {
  const f = path.join(dd, id + '.json'), v = fs.existsSync(f) ? JSON.parse(fs.readFileSync(f, 'utf8')) : {};
  for (const k in nuovi) { v[k] = v[k] || {}; for (const q in nuovi[k]) if (!v[k][q] || nuovi[k][q][1] > v[k][q][1]) v[k][q] = nuovi[k][q]; }
  fs.writeFileSync(f, JSON.stringify(v) + '\n');
}
const radice = path.join(path.dirname(new URL(import.meta.url).pathname.replace(/^\/([A-Za-z]:)/, '$1')), '..'), window = {};
new Function('window', fs.readFileSync(path.join(radice, 'domande.js'), 'utf8'))(window);
const G = new Function(fs.readFileSync(path.join(radice, 'index.html'), 'utf8').match(/<script id="logica">([\s\S]*?)<\/script>/)[1] + ';return Gioco')();
const somma = {}; for (const f of fs.readdirSync(dd)) { const v = JSON.parse(fs.readFileSync(path.join(dd, f), 'utf8')); for (const k in v) for (const q in v[k]) { const s = somma[k + q] = somma[k + q] || [0, 0]; s[0] += v[k][q][0]; s[1] += v[k][q][1]; } }
const tab = window.DOMANDE.map(d => ({ d, s: somma[d.c + G.chiave(d).slice(0, 7)] })).filter(x => x.s).sort((a, b) => b.s[1] - a.s[1]);
const cella = x => '"' + x.replace(/"/g, '""') + '"', FASCIA = { 1: [.6, 1], 2: [.35, .85], 3: [0, .6] };
fs.writeFileSync(path.join(dir, 'domande.csv'), 'categoria;livello;giuste;date;domanda\n' + tab.map(({ d, s }) => [d.c, d.d, s[0], s[1], cella(d.q)].join(';')).join('\n') + '\n');
const storte = tab.filter(({ d, s }) => s[1] >= 8 && (s[0] / s[1] < FASCIA[d.d][0] || s[0] / s[1] > FASCIA[d.d][1]));
fs.appendFileSync(path.join(dir, 'README.md'), `\n## Domande col livello da rivedere\n\n${tab.length} domande con almeno una risposta (tutte in domande.csv). Qui quelle con almeno 8 risposte e un risultato fuori dal loro livello: ${storte.length}.\n\n| Categoria | Livello | Giuste | Domanda |\n|---|---|---|---|\n${storte.map(({ d, s }) => `| ${NOMI[d.c]} | ${['', 'facile', 'media', 'difficile'][d.d]} | ${pc(...s)} di ${s[1]} | ${d.q.replace(/\|/g, '/')} |`).join('\n')}\n`);
console.log('telefoni', telefoni, 'arrivati ora', Object.keys(arrivati).length);
process.exit(0);
