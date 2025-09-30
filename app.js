import 'dotenv/config';
import express from 'express';
import Database from 'better-sqlite3';
import slugify from 'slugify';
import { OpenAI } from 'openai';
import { convert } from 'html-to-text';
import cron from 'node-cron';
import crypto from 'node:crypto';
import sax from 'sax';
import fetch from 'node-fetch';

// ---------- ENV ----------
const PORT = Number(process.env.PORT || 3000);
const SITE_URL = process.env.SITE_URL || `http://localhost:${PORT}`;
const TARGET_LANG = process.env.TARGET_LANG || 'en';
const FEED_URL = process.env.FEED_URL || ''; // Single large XML feed
const MAX_JOBS = Number(process.env.MAX_JOBS || 50000);
const CRON_SCHEDULE = process.env.CRON_SCHEDULE || '0 */6 * * *'; // Every 6 hours
const HAS_OPENAI = !!process.env.OPENAI_API_KEY;
const CLICK_SECRET = process.env.CLICK_SECRET || crypto.randomBytes(16).toString('hex');

// TARGET PROFESSION - the profession to filter for
const TARGET_PROFESSION = process.env.TARGET_PROFESSION || 'lkw-fahrer';

// Keywords for profession matching (lowercase)
const PROFESSION_KEYWORDS = (process.env.PROFESSION_KEYWORDS || 'lkw-fahrer,lkw fahrer,berufskraftfahrer,fernfahrer,lastwagenfahrer')
  .toLowerCase()
  .split(',')
  .map(s => s.trim())
  .filter(Boolean);

// ---------- DB ----------
const db = new Database('jobs.db');
db.pragma('journal_mode = WAL');
db.pragma('synchronous = NORMAL'); // Faster writes
db.pragma('cache_size = -64000'); // 64MB cache

db.exec(`
  CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    guid TEXT UNIQUE,
    source TEXT,
    title TEXT,
    company TEXT,
    description_html TEXT,
    description_short TEXT,
    url TEXT,
    published_at INTEGER,
    slug TEXT UNIQUE,
    tags_csv TEXT DEFAULT '',
    created_at INTEGER DEFAULT (strftime('%s','now'))
  );
  CREATE INDEX IF NOT EXISTS idx_jobs_published ON jobs(published_at DESC, id DESC);
  CREATE INDEX IF NOT EXISTS idx_jobs_slug ON jobs(slug);
  CREATE INDEX IF NOT EXISTS idx_jobs_guid ON jobs(guid);

  CREATE TABLE IF NOT EXISTS tags (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE,
    slug TEXT UNIQUE
  );
  CREATE INDEX IF NOT EXISTS idx_tags_slug ON tags(slug);
  CREATE INDEX IF NOT EXISTS idx_tags_name ON tags(name);

  CREATE TABLE IF NOT EXISTS job_tags (
    job_id INTEGER NOT NULL,
    tag_id INTEGER NOT NULL,
    UNIQUE(job_id, tag_id) ON CONFLICT IGNORE
  );
  CREATE INDEX IF NOT EXISTS idx_job_tags_job_id ON job_tags(job_id);
  CREATE INDEX IF NOT EXISTS idx_job_tags_tag_id ON job_tags(tag_id);

  -- Cache table for expensive counts
  CREATE TABLE IF NOT EXISTS stats_cache (
    key TEXT PRIMARY KEY,
    value INTEGER,
    updated_at INTEGER DEFAULT (strftime('%s','now'))
  );
`);

// Prepared statements
const stmtInsertJob = db.prepare(`
  INSERT OR IGNORE INTO jobs
  (guid, source, title, company, description_html, description_short, url, published_at, slug, tags_csv)
  VALUES
  (@guid, @source, @title, @company, @description_html, @description_short, @url, @published_at, @slug, @tags_csv)
`);
const stmtHasGuid = db.prepare(`SELECT id FROM jobs WHERE guid=? LIMIT 1`);
const stmtBySlug = db.prepare(`SELECT * FROM jobs WHERE slug=? LIMIT 1`);
const stmtById = db.prepare(`SELECT * FROM jobs WHERE id=? LIMIT 1`);

// Cursor-based pagination (much faster than OFFSET)
const stmtPageCursor = db.prepare(`
  SELECT id, title, company, description_short, slug, published_at
  FROM jobs
  WHERE published_at < ? OR (published_at = ? AND id < ?)
  ORDER BY published_at DESC, id DESC
  LIMIT ?
`);
const stmtPageFirst = db.prepare(`
  SELECT id, title, company, description_short, slug, published_at
  FROM jobs
  ORDER BY published_at DESC, id DESC
  LIMIT ?
`);

// Tag queries
const stmtGetTagBySlug = db.prepare(`SELECT * FROM tags WHERE slug=? LIMIT 1`);
const stmtGetTagByName = db.prepare(`SELECT * FROM tags WHERE name=? LIMIT 1`);
const stmtInsertTag = db.prepare(`INSERT OR IGNORE INTO tags (name, slug) VALUES (?, ?)`);
const stmtInsertJobTag = db.prepare(`INSERT OR IGNORE INTO job_tags (job_id, tag_id) VALUES (?, ?)`);
const stmtCountJobsByTagId = db.prepare(`SELECT COUNT(*) AS c FROM job_tags WHERE tag_id=?`);
const stmtJobsByTagCursor = db.prepare(`
  SELECT j.id, j.title, j.company, j.description_short, j.slug, j.published_at
  FROM jobs j
  JOIN job_tags jt ON jt.job_id = j.id
  JOIN tags t ON t.id = jt.tag_id
  WHERE t.slug = ? AND (j.published_at < ? OR (j.published_at = ? AND j.id < ?))
  ORDER BY j.published_at DESC, j.id DESC
  LIMIT ?
`);
const stmtJobsByTagFirst = db.prepare(`
  SELECT j.id, j.title, j.company, j.description_short, j.slug, j.published_at
  FROM jobs j
  JOIN job_tags jt ON jt.job_id = j.id
  JOIN tags t ON t.id = jt.tag_id
  WHERE t.slug = ?
  ORDER BY j.published_at DESC, j.id DESC
  LIMIT ?
`);

const stmtPopularTags = db.prepare(`
  SELECT t.name, t.slug, COUNT(*) AS cnt
  FROM tags t
  JOIN job_tags jt ON jt.tag_id = t.id
  GROUP BY t.id
  HAVING cnt >= ?
  ORDER BY cnt DESC, t.name ASC
  LIMIT ?
`);

const stmtRecent = db.prepare(`
  SELECT title, slug, published_at FROM jobs
  ORDER BY published_at DESC, id DESC
  LIMIT ?
`);

// Stats cache
const stmtGetCache = db.prepare(`SELECT value FROM stats_cache WHERE key=? AND updated_at > ?`);
const stmtSetCache = db.prepare(`
  INSERT OR REPLACE INTO stats_cache (key, value, updated_at) 
  VALUES (?, ?, strftime('%s','now'))
`);

function getCachedCount(ttlSeconds = 300) {
  const cutoff = Math.floor(Date.now() / 1000) - ttlSeconds;
  const cached = stmtGetCache.get('total_jobs', cutoff);
  if (cached) return cached.value;
  
  const count = db.prepare(`SELECT COUNT(*) as c FROM jobs`).get().c;
  stmtSetCache.run('total_jobs', count);
  return count;
}

// Cleanup old jobs (keep most recent MAX_JOBS)
const stmtDeleteOld = db.prepare(`
  DELETE FROM jobs WHERE id IN (
    SELECT id FROM jobs ORDER BY published_at DESC, id DESC LIMIT -1 OFFSET ?
  )
`);

// ---------- Helpers ----------
const openai = HAS_OPENAI ? new OpenAI({ apiKey: process.env.OPENAI_API_KEY }) : null;

const mkSlug = (s) => slugify(String(s || 'job'), { lower: true, strict: true }).slice(0, 120);
const unixtime = (d) => Math.floor(new Date(d).getTime() / 1000);

function truncateWords(txt, n = 60) {
  const words = (txt || '').split(/\s+/);
  if (words.length <= n) return txt || '';
  return words.slice(0, n).join(' ') + '…';
}

function uniqNormTags(tags = []) {
  const seen = new Set();
  const out = [];
  for (let t of tags) {
    if (!t) continue;
    t = String(t).trim().toLowerCase();
    if (!t) continue;
    if (seen.has(t)) continue;
    seen.add(t);
    out.push(t);
  }
  return out.slice(0, 8);
}

function tagSlug(t) { return mkSlug(t); }

// Check if job matches target profession
function matchesProfession(title = '', company = '', description = '') {
  const text = `${title} ${company} ${description}`.toLowerCase();
  
  // Must match at least one keyword
  return PROFESSION_KEYWORDS.some(keyword => text.includes(keyword));
}

// Extract tags related to profession
const PROFESSION_TAGS = {
  'lkw-fahrer': [
    // Führerscheinklassen (License classes)
    'führerschein ce', 'führerschein c', 'führerschein c1', 'führerschein c1e', 'klasse ce', 'klasse c',
    // Qualifikationen (Certifications)
    'berufskraftfahrerqualifikation', 'bkf', 'beschleunigte grundqualifikation', 'adr-schein', 'adr', 
    'gefahrgut', 'gabelstaplerschein', 'ladungssicherung', 'digitaler tachograph',
    // Fahrzeugtypen (Vehicle types)
    'sattelzug', 'sattelschlepper', 'solo', 'gliederzug', 'kipper', 'pritsche', 'plane',
    'kühlfahrzeug', 'tiefkühler', 'tankwagen', 'silo', 'wechselbrücke', 'container',
    // Einsatzbereich (Work area)
    'fernverkehr', 'fernfahrer', 'nahverkehr', 'regional', 'national', 'international',
    'werksverkehr', 'baustellenverkehr', 'distribution', 'spedition',
    // Besondere Anforderungen (Special requirements)
    '40-tonner', '7.5-tonner', '12-tonner', 'schwerlast', 'überbreite', 'überlänge',
    'nachtfahrten', 'wochenendarbeit', 'schichtarbeit', 'tourplanung'
  ],
  'truck driver': ['class 1', 'class a', 'cdl', 'long haul', 'regional', 'local', 'tanker', 'flatbed', 'otr', 'hazmat'],
  'software engineer': ['javascript', 'python', 'java', 'react', 'node', 'backend', 'frontend', 'full stack', 'devops'],
  'nurse': ['rn', 'lpn', 'icu', 'emergency', 'pediatric', 'surgical', 'critical care', 'oncology'],
  'electrician': ['commercial', 'residential', 'industrial', 'apprentice', 'journeyman', 'master electrician'],
  'mechanic': ['automotive', 'diesel', 'heavy equipment', 'marine', 'aircraft', 'ase certified'],
  'welder': ['mig', 'tig', 'stick', 'flux core', 'pipe welding', 'structural', 'stainless steel'],
  'warehouse': ['forklift', 'reach truck', 'picker', 'packer', 'shipping', 'receiving', 'inventory'],
};

function extractTags({ title = '', company = '', html = '' }) {
  const text = `${title} ${company} ${convert(html || '', { wordwrap: 120 }).slice(0, 1000)}`.toLowerCase();
  
  // Get profession-specific tags - handle both 'lkw-fahrer' and 'truck driver' keys
  const profKey = TARGET_PROFESSION.toLowerCase();
  const profTags = PROFESSION_TAGS[profKey] || PROFESSION_TAGS['truck driver'] || [];
  const found = profTags.filter(tag => text.includes(tag));
  
  // Add general tags (German + English)
  if (/(remote|homeoffice|home office)/i.test(text)) found.push('remote');
  if (/(vollzeit|full time|full-time)/i.test(text)) found.push('vollzeit');
  if (/(teilzeit|part time|part-time)/i.test(text)) found.push('teilzeit');
  if (/(festanstellung|unbefristet|permanent)/i.test(text)) found.push('festanstellung');
  if (/(befristet|temporary|zeitarbeit)/i.test(text)) found.push('befristet');
  
  // Add profession itself
  found.push(TARGET_PROFESSION.toLowerCase());
  
  return uniqNormTags(found);
}

function parseMeta(textHTML = '', title = '') {
  const text = (convert(textHTML, { wordwrap: 1000 }) + ' ' + title).toLowerCase();

  let employmentType = 'FULL_TIME';
  if (/(teilzeit|part[-\s]?time)\b/i.test(text)) employmentType = 'PART_TIME';
  else if (/(zeitarbeit|befristet|contract)\b/i.test(text)) employmentType = 'CONTRACTOR';
  else if (/(praktikum|intern|ausbildung)\b/i.test(text)) employmentType = 'INTERN';
  else if (/(temporary|seasonal|saisonarbeit)\b/i.test(text)) employmentType = 'TEMPORARY';

  const isRemote = /(remote|homeoffice|home office|work from home|telecommute)/i.test(text);

  // Currency + salary range (German + international)
  let currency = null, min = null, max = null, unit = 'HOUR';
  if (/\b(jahr|jährlich|year|yearly|per year|annually)\b/i.test(text)) unit = 'YEAR';
  else if (/\b(monat|monthly|per month|pro monat)\b/i.test(text)) unit = 'MONTH';
  else if (/\b(woche|week|weekly|pro woche)\b/i.test(text)) unit = 'WEEK';
  else if (/\b(tag|day|daily|pro tag)\b/i.test(text)) unit = 'DAY';
  else if (/\b(stunde|hour|hourly|pro stunde)\b/i.test(text)) unit = 'HOUR';

  // Find currency
  const cMatch = text.match(/\b(eur|euro|usd|chf|gbp)\b|[€$£]/i);
  if (cMatch) {
    const c = cMatch[0].toUpperCase();
    currency = (c === '€' || c === 'EUR' || c === 'EURO') ? 'EUR'
      : (c === '$' || c === 'USD') ? 'USD'
      : (c === '£' || c === 'GBP') ? 'GBP'
      : c === 'CHF' ? 'CHF' : null;
  }

  // Numbers: ranges like 2.500-3.500 or 2500-3500 (German uses . as thousand separator)
  const range = text.match(/(\d{1,2}[.,]?\d{3,6})\s*[-–—bis]\s*(\d{1,2}[.,]?\d{3,6})/i);
  if (range) {
    min = Number(range[1].replace(/[.,]/g, '')); 
    max = Number(range[2].replace(/[.,]/g, ''));
  } else {
    const one = text.match(/(?:ab|from|von)\s*(\d{1,2}[.,]?\d{3,6})|(\d{1,2}[.,]?\d{3,6})\s*(?:\+|bis)/i);
    if (one) { 
      const val = one[1] || one[2];
      min = Number(val.replace(/[.,]/g, '')); 
    }
  }

  return { employmentType, isRemote, salary: (currency && (min || max)) ? { currency, min, max, unit } : null };
}

async function rewriteJobRich({ title, company, html }) {
  const plain = convert(html || '', {
    wordwrap: 120,
    selectors: [{ selector: 'a', options: { ignoreHref: true } }]
  }).slice(0, 9000);

  if (!HAS_OPENAI) {
    const paragraphs = plain.split(/\n+/).filter(Boolean).slice(0, 6).map(p => `<p>${p}</p>`).join('\n');
    const fallbackHTML = `
<section><h2>About the role</h2>${paragraphs || '<p>Details provided by the employer.</p>'}</section>
<section><h2>Responsibilities</h2><ul><li>Perform core duties as described.</li></ul></section>
<section><h2>Requirements</h2><ul><li>Relevant experience or willingness to learn.</li></ul></section>
<section><h2>How to apply</h2><p>Use the Apply button to proceed.</p></section>`.trim();

    return {
      short: truncateWords(plain, 45),
      html: fallbackHTML,
      tags: extractTags({ title, company, html })
    };
  }

  const system = `You are a job content editor specializing in ${TARGET_PROFESSION} positions. Create structured HTML description.
Language: ${TARGET_LANG}. Output THREE sections:

SHORT: 35-60 words plain text summary

HTML: Well-structured with sections for: About the role, Responsibilities, Requirements, Benefits, Compensation, Location & Schedule, How to apply

TAGS: JSON array of 3-8 relevant lowercase tags specific to ${TARGET_PROFESSION} work`;

  const user = `Job: ${title || 'N/A'}\nCompany: ${company || 'N/A'}\nText:\n${plain}`;

  try {
    const resp = await openai.chat.completions.create({
      model: "gpt-4o-mini",
      temperature: 0.2,
      messages: [
        { role: "system", content: system },
        { role: "user", content: user }
      ]
    });

    const out = resp.choices?.[0]?.message?.content || '';
    const shortMatch = out.match(/SHORT[\s\S]*?:([\s\S]*?)HTML/i);
    const htmlMatch = out.match(/HTML[\s\S]*?:([\s\S]*?)TAGS/i);
    const tagsMatch = out.match(/TAGS[\s\S]*?:([\s\S]*)$/i);

    const short = (shortMatch?.[1] || out).trim().slice(0, 600);
    const htmlOut = (htmlMatch?.[1] || `<section><h2>About</h2><p>${short}</p></section>`).trim();
    
    let tagsParsed = null;
    try {
      const m = (tagsMatch?.[1] || '').match(/\[[\s\S]*\]/);
      if (m) tagsParsed = JSON.parse(m[0]);
    } catch {}
    
    const tags = uniqNormTags(tagsParsed || extractTags({ title, company, html }));

    return { short, html: htmlOut, tags };
  } catch (e) {
    console.error('OpenAI error:', e.message);
    return {
      short: truncateWords(plain, 45),
      html: `<section><h2>About</h2><p>${truncateWords(plain, 100)}</p></section>`,
      tags: extractTags({ title, company, html })
    };
  }
}

function upsertTagsForJob(jobId, tags = []) {
  const insertTag = db.transaction((names) => {
    for (const name of names) {
      const slug = tagSlug(name);
      stmtInsertTag.run(name, slug);
      const t = stmtGetTagByName.get(name);
      if (t) stmtInsertJobTag.run(jobId, t.id);
    }
  });
  insertTag(tags);
}

// ---------- XML FEED PROCESSOR (SAX Streaming) ----------
export async function processFeed() {
  if (!FEED_URL) {
    console.log('No FEED_URL configured');
    return;
  }

  console.log(`Fetching XML feed: ${FEED_URL}`);
  console.log(`Filtering for profession: ${TARGET_PROFESSION}`);
  console.log(`Keywords: ${PROFESSION_KEYWORDS.join(', ')}`);
  console.log('Starting streaming XML parser...');

  const response = await fetch(FEED_URL);
  
  // node-fetch returns a Node.js stream, not a Web Stream
  const stream = response.body;

  let matched = 0;
  let processed = 0;
  let skipped = 0;

  const batchSize = 100;
  const insertBatch = db.transaction((jobs) => {
    for (const job of jobs) {
      stmtInsertJob.run(job);
      const inserted = stmtHasGuid.get(job.guid);
      if (inserted) {
        upsertTagsForJob(inserted.id, job.tags_csv.split(', ').filter(Boolean));
      }
    }
  });

  let batch = [];
  
  // SAX parser state
  let currentItem = null;
  let currentTag = '';
  let currentText = '';

  const parser = sax.createStream(true, { 
    trim: true,
    normalize: true 
  });

  parser.on('opentag', (node) => {
    currentTag = node.name.toLowerCase();
    currentText = '';
    
    // Start of new job item (this feed uses <job>, not <item>)
    if (currentTag === 'job') {
      currentItem = {
        title: '',
        description: '',
        company: '',
        link: '',
        guid: '',
        pubDate: new Date().toISOString()
      };
    }
  });

  parser.on('text', (text) => {
    // Accumulate text - CDATA comes through as regular text events
    currentText += text;
  });
  
  parser.on('cdata', (text) => {
    // Also handle explicit CDATA events
    currentText += text;
  });

  parser.on('closetag', (tagName) => {
    tagName = tagName.toLowerCase();
    
    if (!currentItem) return;

    // Map Jooble feed fields (only for top-level fields inside <job>)
    switch (tagName) {
      case 'title':
        currentItem.title = currentText.trim();
        break;
      case 'description':
        currentItem.description = currentText.trim();
        break;
      case 'company':
        currentItem.company = currentText.trim();
        break;
      case 'url':
        currentItem.link = currentText.trim();
        break;
      case 'guid':
      case 'referencenumber':
        if (!currentItem.guid) currentItem.guid = currentText.trim();
        break;
      case 'date_updated':
        currentItem.pubDate = currentText.trim();
        break;
    }

    // End of job item - collect it for processing
    if (tagName === 'job') {
      processed++;
      
      // Debug: Log first 5 items to see structure
      if (processed <= 5) {
        console.log('\n--- DEBUG Item', processed, '---');
        console.log('Title:', currentItem.title.slice(0, 100));
        console.log('Company:', currentItem.company.slice(0, 50));
        console.log('Description:', currentItem.description.slice(0, 100));
        console.log('Link:', currentItem.link.slice(0, 100));
      }
      
      if (processed % 10000 === 0) {
        console.log(`Processed ${processed.toLocaleString()} items (matched: ${matched.toLocaleString()}, skipped: ${skipped.toLocaleString()})`);
      }

      const guid = currentItem.guid || currentItem.link || `job-${processed}`;

      // Skip if already exists
      if (stmtHasGuid.get(guid)) {
        skipped++;
        currentItem = null;
        return;
      }

      // Filter by profession
      const searchText = `${currentItem.title} ${currentItem.company} ${currentItem.description}`.toLowerCase();
      
      // Debug: Check first 10 items that might match
      if (processed <= 10 && searchText.includes('fahrer')) {
        console.log('  → Contains "fahrer"! Full keywords check:', PROFESSION_KEYWORDS.map(k => searchText.includes(k)));
      }
      
      if (!matchesProfession(currentItem.title, currentItem.company, currentItem.description)) {
        skipped++;
        currentItem = null;
        return;
      }

      matched++;

      // Add to batch for processing (don't await here - process batch later)
      batch.push({
        rawTitle: currentItem.title,
        rawCompany: currentItem.company,
        rawDescription: currentItem.description,
        guid,
        source: new URL(FEED_URL).hostname,
        url: currentItem.link,
        published_at: unixtime(currentItem.pubDate)
      });

      currentItem = null;
    }
  });

  parser.on('error', (err) => {
    console.error('SAX Parser Error:', err.message);
  });

  // Pipe the stream through the parser
  await new Promise((resolve, reject) => {
    stream.pipe(parser);
    
    parser.on('end', async () => {
      // Process the collected batch
      if (batch.length > 0) {
        console.log(`\nProcessing ${batch.length} matched jobs...`);
        
        const processedBatch = [];
        for (const rawJob of batch) {
          const { short, html, tags } = await rewriteJobRich({ 
            title: rawJob.rawTitle, 
            company: rawJob.rawCompany, 
            html: rawJob.rawDescription 
          });
          
          const slug = mkSlug(`${rawJob.rawTitle}-${rawJob.rawCompany}`) || mkSlug(rawJob.rawTitle) || mkSlug(rawJob.guid);
          
          processedBatch.push({
            guid: rawJob.guid,
            source: rawJob.source,
            title: rawJob.rawTitle || 'Untitled',
            company: rawJob.rawCompany || '',
            description_html: html,
            description_short: truncateWords(short, 60),
            url: rawJob.url || '',
            published_at: rawJob.published_at,
            slug,
            tags_csv: tags.join(', ')
          });
          
          // Process in sub-batches to avoid memory issues
          if (processedBatch.length >= batchSize) {
            insertBatch(processedBatch);
            processedBatch.length = 0; // Clear array
          }
        }
        
        // Insert remaining
        if (processedBatch.length > 0) {
          insertBatch(processedBatch);
        }
      }
      
      resolve();
    });
    
    parser.on('error', reject);
    stream.on('error', reject);
  });

  console.log(`\n✓ Processed ${processed.toLocaleString()} items, matched ${matched.toLocaleString()}, skipped ${skipped.toLocaleString()}`);

  // Cleanup old jobs if over limit
  const total = getCachedCount(0); // Force recount
  if (total > MAX_JOBS) {
    console.log(`Cleaning up: keeping ${MAX_JOBS} most recent jobs`);
    stmtDeleteOld.run(MAX_JOBS);
    stmtSetCache.run('total_jobs', MAX_JOBS);
  }
}

// ---------- HTTP ----------
const app = express();
app.use(express.urlencoded({ extended: false }));

const baseCss = `
:root{font-family:system-ui,-apple-system,Segoe UI,Roboto,Arial}
body{margin:0;background:#f7f7f9;color:#222}
.wrap{max-width:900px;margin:0 auto;padding:16px}
header.wrap{display:flex;justify-content:space-between;align-items:center}
a{text-decoration:none}
nav a{margin-left:12px;color:#555}
.list{list-style:none;padding:0;margin:0}
.card{background:#fff;border-radius:12px;padding:16px;margin:12px 0;box-shadow:0 1px 4px rgba(0,0,0,.06)}
.muted{color:#666}.small{font-size:12px}
.pager{display:flex;gap:8px;margin:16px 0}
.pager a,.pager .current{padding:6px 10px;background:#fff;border-radius:8px;color:#111;box-shadow:0 1px 3px rgba(0,0,0,.05)}
.pager .disabled{opacity:0.5;pointer-events:none}
.btn{display:inline-block;padding:10px 14px;background:#111;color:#fff;border-radius:10px;border:0;cursor:pointer}
.content p{line-height:1.5}
.tags{display:flex;flex-wrap:wrap;gap:8px;margin-top:8px}
.tag{background:#eef;border-radius:999px;padding:4px 10px;font-size:12px;color:#223}
`;

function layout({ title, body, metaExtra = '' }) {
  return `<!doctype html>
<html lang="${TARGET_LANG}">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <title>${title ? `${escapeHtml(title)} · ` : ''}${escapeHtml(TARGET_PROFESSION)} Jobs</title>
  <meta name="description" content="Find ${escapeHtml(TARGET_PROFESSION)} jobs and career opportunities"/>
  <link rel="alternate" type="application/rss+xml" title="Feed" href="/feed.xml"/>
  <style>${baseCss}</style>
  ${metaExtra}
</head>
<body>
  <header class="wrap">
    <h1><a href="/" style="color:#111">${escapeHtml(TARGET_PROFESSION)} Jobs</a></h1>
    <nav>
      <a href="/feed.xml">RSS</a>
      <a href="/sitemap.xml">Sitemap</a>
      <a href="/tags">Tags</a>
    </nav>
  </header>
  <main class="wrap">
    ${body}
  </main>
  <footer class="wrap">
    <p class="muted small">© ${new Date().getFullYear()} · ${escapeHtml(TARGET_PROFESSION)} Jobs</p>
  </footer>
</body>
</html>`;
}

function escapeHtml(s = '') {
  return String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
}

// HOME with cursor pagination
app.get('/', (req, res) => {
  const pageSize = 50;
  const cursor = req.query.cursor || '';
  
  let rows;
  if (!cursor) {
    rows = stmtPageFirst.all(pageSize);
  } else {
    const [pub, id] = cursor.split('-').map(Number);
    if (!pub || !id) return res.status(400).send('Invalid cursor');
    rows = stmtPageCursor.all(pub, pub, id, pageSize);
  }

  const total = getCachedCount();
  const hasMore = rows.length === pageSize;
  const nextCursor = hasMore ? `${rows[rows.length - 1].published_at}-${rows[rows.length - 1].id}` : null;

  const items = rows.map(r => `
    <li class="card">
      <h2><a href="/job/${r.slug}">${escapeHtml(r.title)}</a></h2>
      ${r.company ? `<div class="muted">${escapeHtml(r.company)}</div>` : ''}
      <p>${escapeHtml(r.description_short)}</p>
      <div class="muted small">${new Date(r.published_at * 1000).toLocaleDateString()}</div>
    </li>`).join('');

  const popular = stmtPopularTags.all(5, 50);
  const tagsBlock = popular.length ? `
    <section>
      <h3>Popular tags</h3>
      <div class="tags">
        ${popular.map(t => `<a class="tag" href="/tag/${t.slug}">${escapeHtml(t.name)} (${t.cnt})</a>`).join('')}
      </div>
    </section>` : '';

  const pager = hasMore ? `
    <div class="pager">
      ${cursor ? `<a href="/">← First</a>` : ''}
      ${nextCursor ? `<a href="/?cursor=${nextCursor}">Next →</a>` : '<span class="disabled">Next</span>'}
    </div>` : '';

  res.send(layout({
    title: 'Latest Jobs',
    body: `
      <p class="muted">Showing ${escapeHtml(TARGET_PROFESSION)} positions · ${total.toLocaleString()} total jobs</p>
      ${tagsBlock}
      <ul class="list">${items || '<li class="card">No jobs yet. Visit /fetch to import.</li>'}</ul>
      ${pager}`
  }));
});

// TAG PAGE with cursor
app.get('/tag/:slug', (req, res) => {
  const slug = req.params.slug;
  const tag = stmtGetTagBySlug.get(slug);
  if (!tag) return res.status(404).send('Not found');

  const pageSize = 50;
  const cursor = req.query.cursor || '';

  let rows;
  if (!cursor) {
    rows = stmtJobsByTagFirst.all(slug, pageSize);
  } else {
    const [pub, id] = cursor.split('-').map(Number);
    if (!pub || !id) return res.status(400).send('Invalid cursor');
    rows = stmtJobsByTagCursor.all(slug, pub, pub, id, pageSize);
  }

  const cnt = stmtCountJobsByTagId.get(tag.id).c;
  const hasMore = rows.length === pageSize;
  const nextCursor = hasMore ? `${rows[rows.length - 1].published_at}-${rows[rows.length - 1].id}` : null;

  const items = rows.map(r => `
    <li class="card">
      <h2><a href="/job/${r.slug}">${escapeHtml(r.title)}</a></h2>
      ${r.company ? `<div class="muted">${escapeHtml(r.company)}</div>` : ''}
      <p>${escapeHtml(r.description_short)}</p>
      <div class="muted small">${new Date(r.published_at * 1000).toLocaleDateString()}</div>
    </li>`).join('');

  const pager = hasMore || cursor ? `
    <div class="pager">
      ${cursor ? `<a href="/tag/${slug}">← First</a>` : ''}
      ${nextCursor ? `<a href="/tag/${slug}?cursor=${nextCursor}">Next →</a>` : ''}
    </div>` : '';

  res.send(layout({
    title: `Tag: ${tag.name}`,
    body: `
      <nav class="muted small"><a href="/">Home</a> › <a href="/tags">Tags</a> › ${escapeHtml(tag.name)}</nav>
      <h1>Tag: ${escapeHtml(tag.name)}</h1>
      <p class="muted">${cnt} jobs</p>
      <ul class="list">${items || '<li class="card">No jobs yet.</li>'}</ul>
      ${pager}`
  }));
});

// ALL TAGS
app.get('/tags', (req, res) => {
  const popular = stmtPopularTags.all(1, 500);
  const body = popular.length ? `
    <h1>All tags</h1>
    <div class="tags">
      ${popular.map(t => `<a class="tag" href="/tag/${t.slug}">${escapeHtml(t.name)} (${t.cnt})</a>`).join('')}
    </div>` : `<h1>Tags</h1><p class="muted">No tags yet.</p>`;

  res.send(layout({ title: 'Tags', body }));
});

// JOB PAGE
app.get('/job/:slug', (req, res) => {
  const job = stmtBySlug.get(req.params.slug);
  if (!job) return res.status(404).send('Not found');

  const token = crypto.createHmac('sha256', CLICK_SECRET).update(String(job.id)).digest('hex').slice(0, 16);

  const tags = (job.tags_csv || '').split(',').map(s => s.trim()).filter(Boolean);
  const tagsHtml = tags.length ? `
    <div class="tags">
      ${tags.map(name => `<a class="tag" href="/tag/${tagSlug(name)}">${escapeHtml(name)}</a>`).join('')}
    </div>` : '';

  const meta = parseMeta(job.description_html || '', job.title || '');
  const datePostedISO = new Date(job.published_at * 1000).toISOString();
  const validThrough = new Date(Date.now() + 30 * 24 * 3600 * 1000).toISOString();

  const jobPostingJson = {
    "@context": "https://schema.org",
    "@type": "JobPosting",
    "title": job.title,
    "description": job.description_html,
    "datePosted": datePostedISO,
    "validThrough": validThrough,
    "employmentType": meta.employmentType,
    "hiringOrganization": {
      "@type": "Organization",
      "name": job.company || "Unknown"
    },
    ...(meta.isRemote ? { "jobLocationType": "TELECOMMUTE" } : {}),
    ...(meta.salary ? {
      "baseSalary": {
        "@type": "MonetaryAmount",
        "currency": meta.salary.currency,
        "value": {
          "@type": "QuantitativeValue",
          ...(meta.salary.min ? { "minValue": meta.salary.min } : {}),
          ...(meta.salary.max ? { "maxValue": meta.salary.max } : {})
        }
      }
    } : {})
  };

  const metaExtra = `<script type="application/ld+json">${JSON.stringify(jobPostingJson)}</script>`;

  const body = `
  <nav class="muted small"><a href="/">Home</a> › ${escapeHtml(job.title)}</nav>
  <article class="card">
    <h1>${escapeHtml(job.title)}</h1>
    ${job.company ? `<div class="muted">${escapeHtml(job.company)}</div>` : ''}
    <div class="muted small">${new Date(job.published_at * 1000).toLocaleDateString()}</div>
    ${tagsHtml}
    <div class="content">${job.description_html || ''}</div>
    <form method="POST" action="/go" style="margin-top:12px">
      <input type="hidden" name="id" value="${job.id}"/>
      <input type="hidden" name="t" value="${token}"/>
      <button class="btn" type="submit">Apply / View Source</button>
    </form>
  </article>`;

  res.send(layout({ title: job.title, body, metaExtra }));
});

// /go - redirect to source
app.post('/go', (req, res) => {
  res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  const id = Number(req.body?.id || 0);
  const t = String(req.body?.t || '');
  if (!id || !t) return res.status(400).send('Bad request');

  const expect = crypto.createHmac('sha256', CLICK_SECRET).update(String(id)).digest('hex').slice(0, 16);
  if (t !== expect) return res.status(403).send('Forbidden');

  const job = stmtById.get(id);
  if (!job || !job.url) return res.status(404).send('Not found');
  return res.redirect(302, job.url);
});

app.get('/go', (_req, res) => {
  res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  return res.status(405).send('Method Not Allowed');
});

// robots.txt
app.get('/robots.txt', (_req, res) => {
  res.type('text/plain').send(`User-agent: *\nDisallow: /go\n`);
});

// sitemap
app.get('/sitemap.xml', (req, res) => {
  const recent = stmtRecent.all(10000);
  const urls = recent.map(r => `
    <url>
      <loc>${SITE_URL}/job/${r.slug}</loc>
      <lastmod>${new Date(r.published_at * 1000).toISOString()}</lastmod>
      <changefreq>weekly</changefreq>
    </url>`).join('');
  res.set('Content-Type', 'application/xml').send(`<?xml version="1.0" encoding="UTF-8"?>
  <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
    <url><loc>${SITE_URL}/</loc><changefreq>hourly</changefreq></url>
    ${urls}
  </urlset>`);
});

// RSS
app.get('/feed.xml', (req, res) => {
  const recent = stmtRecent.all(100);
  const items = recent.map(r => `
    <item>
      <title><![CDATA[${r.title}]]></title>
      <link>${SITE_URL}/job/${r.slug}</link>
      <guid>${SITE_URL}/job/${r.slug}</guid>
      <pubDate>${new Date(r.published_at * 1000).toUTCString()}</pubDate>
    </item>`).join('');
  res.set('Content-Type', 'application/rss+xml').send(`<?xml version="1.0" encoding="UTF-8"?>
  <rss version="2.0"><channel>
    <title>${escapeHtml(TARGET_PROFESSION)} Jobs</title>
    <link>${SITE_URL}</link>
    <description>Latest ${escapeHtml(TARGET_PROFESSION.toLowerCase())} job opportunities</description>
    ${items}
  </channel></rss>`);
});

// manual fetch
app.get('/fetch', async (_req, res) => {
  res.write('Processing feed...\n');
  try {
    await processFeed();
    res.end('✓ Done');
  } catch (e) {
    res.end(`Error: ${e.message}`);
  }
});

// Initial fetch on boot (non-blocking)
processFeed().catch(console.error);

// Cron
cron.schedule(CRON_SCHEDULE, () => {
  console.log('CRON: Processing feed...');
  processFeed().catch(console.error);
});

// Start
app.listen(PORT, () => {
  console.log(`\n${TARGET_PROFESSION} Jobs Board`);
  console.log(`Server: ${SITE_URL}`);
  console.log(`Profession: ${TARGET_PROFESSION}`);
  console.log(`Keywords: ${PROFESSION_KEYWORDS.join(', ')}\n`);
});