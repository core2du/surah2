// surah-hadith-monitor.js
const axios = require('axios');
const cheerio = require('cheerio');
const Database = require('better-sqlite3');
const pLimit = require('p-limit');
const { createHash } = require('crypto');
const ProgressBar = require('cli-progress');
const fs = require('fs');
const express = require('express');

// ============ Health Check Server (بسيط جدًا) ============
// الغرض الوحيد: يخلي المنصة تعرف إن التطبيق "حي".
// مش بيتدخل في شغل المراقبة خالص.
const app = express();
const PORT = process.env.PORT || 3000;

app.get('/', (req, res) => {
  res.status(200).send('OK');
});

app.get('/health', (req, res) => {
  res.status(200).json({ status: 'running', time: new Date().toISOString() });
});

const httpServer = app.listen(PORT, '0.0.0.0', () => {
  console.log(`✅ Health check server listening on port ${PORT}`);
});

httpServer.on('error', (err) => {
  // لو البورت مشغول أو فيه مشكلة، مش هنوقف التطبيق
  console.log(`⚠️ Health check server error (مش هتوقف المراقبة): ${err.message}`);
});

// ============ الإعدادات ============
const BASE_URL = 'https://surahquran.com';
const TOTAL_SURAHS = 114;
const TOTAL_HADITHS = 131826;
const CONCURRENCY = 5;
const REQUESTS_PER_SECOND = 5;
const REQUEST_TIMEOUT = 15000;
const STREAM_STALL_TIMEOUT = 30000;
const COMPARISON_INTERVAL_MS = 5 * 60 * 60 * 1000; // 5 ساعات
const ONE_MINUTE_MS = 60 * 1000;
const MAX_RETRIES = 3;
const DB_PATH = process.env.DB_PATH || 'monitor.sqlite';

// ============ تتبع الباندويث ============
let totalBytes = 0;
let totalRequests = 0;

function formatBytes(bytes) {
  if (bytes < 1024) return bytes + ' B';
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(2) + ' KB';
  return (bytes / (1024 * 1024)).toFixed(2) + ' MB';
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }
function sha256(text) { return createHash('sha256').update(text).digest('hex'); }

// ============ Rate Limiter ============
class RateLimiter {
  constructor(rps) {
    this.interval = 1000 / rps;
    this.nextAllowed = 0;
  }
  async wait() {
    const now = Date.now();
    const wait = Math.max(0, this.nextAllowed - now);
    this.nextAllowed = Math.max(now, this.nextAllowed) + this.interval;
    if (wait > 0) await sleep(wait);
  }
}
const rateLimiter = new RateLimiter(REQUESTS_PER_SECOND);

// ============ خطأ كشف التغيير ============
class ChangeDetectedError extends Error {
  constructor(message, details = {}) {
    super(message);
    this.name = 'ChangeDetectedError';
    this.details = details;
  }
}

// ============ Retry Wrapper ============
async function withRetry(fn, maxRetries = MAX_RETRIES, baseDelay = 2000) {
  let lastError;
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      return await fn();
    } catch (err) {
      lastError = err;
      if (err.response && err.response.status === 404) throw err;
      if (attempt < maxRetries) {
        const delay = baseDelay * attempt;
        console.log(`⚠️ محاولة ${attempt}/${maxRetries} فشلت: ${err.message}. انتظار ${delay}ms...`);
        await sleep(delay);
      }
    }
  }
  throw lastError;
}

// ============ قاعدة البيانات ============
const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.pragma('synchronous = NORMAL');

db.exec(`
  CREATE TABLE IF NOT EXISTS surahs (
    number INTEGER PRIMARY KEY,
    content TEXT,
    hash TEXT,
    url TEXT,
    updated_at INTEGER
  );
  CREATE TABLE IF NOT EXISTS hadiths (
    number INTEGER PRIMARY KEY,
    hadith_text TEXT,
    narrator TEXT,
    grade TEXT,
    scholar TEXT,
    source_book TEXT,
    hadith_number TEXT,
    scholar_verdict TEXT,
    description TEXT,
    keywords TEXT,
    hash TEXT,
    url TEXT,
    updated_at INTEGER
  );
`);

// ترحيل الأعمدة الجديدة لو الجدول قديم
(function migrate() {
  const cols = db.prepare("PRAGMA table_info(hadiths)").all().map(c => c.name);
  const needed = ['hadith_text', 'narrator', 'grade', 'scholar', 'source_book', 'hadith_number', 'scholar_verdict'];
  for (const col of needed) {
    if (!cols.includes(col)) {
      try { db.exec(`ALTER TABLE hadiths ADD COLUMN ${col} TEXT`); } catch (e) {}
    }
  }
})();

// ============ Graceful Shutdown ============
let shuttingDown = false;
function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`\n🛑 ${signal} received، جاري إغلاق قاعدة البيانات...`);
  try { httpServer.close(); } catch (e) {}
  try { db.pragma('wal_checkpoint(TRUNCATE)'); } catch (e) {}
  try { db.close(); } catch (e) {}
  console.log('✅ تم الإغلاق بنجاح.');
  process.exit(0);
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

// ============ جلب صفحات السور ============
async function fetchPage(url) {
  return withRetry(async () => {
    await rateLimiter.wait();
    totalRequests++;
    try {
      const response = await axios.get(url, {
        timeout: REQUEST_TIMEOUT,
        headers: { 'User-Agent': 'Mozilla/5.0 (compatible; SurahHadithMonitor/1.0)' },
      });
      totalBytes += Buffer.byteLength(response.data, 'utf8');
      return response.data;
    } catch (error) {
      if (error.response && error.response.status === 404) return null;
      throw error;
    }
  });
}

// ============ جلب صفحة حديث (streaming + إيقاف مبكر) ============
async function fetchHadithPage(url) {
  return withRetry(async () => {
    await rateLimiter.wait();
    totalRequests++;
    try {
      const response = await axios.get(url, {
        timeout: REQUEST_TIMEOUT,
        responseType: 'stream',
        headers: { 'User-Agent': 'Mozilla/5.0 (compatible; SurahHadithMonitor/1.0)' },
      });

      response.data.setEncoding('utf8');

      return await new Promise((resolve, reject) => {
        let data = '';
        let foundArticle = false;
        let resolved = false;
        let stallTimer;

        const clearStall = () => { if (stallTimer) { clearTimeout(stallTimer); stallTimer = null; } };

        const finish = (result) => {
          if (resolved) return;
          resolved = true;
          clearStall();
          resolve(result);
        };

        const resetStall = () => {
          clearStall();
          stallTimer = setTimeout(() => {
            if (resolved) return;
            try { response.data.destroy(); } catch (e) {}
            resolved = true;
            reject(new Error('Stream stalled (no data for ' + (STREAM_STALL_TIMEOUT / 1000) + 's)'));
          }, STREAM_STALL_TIMEOUT);
        };

        resetStall();

        response.data.on('data', chunk => {
          if (resolved) return;
          resetStall();
          data += chunk;
          totalBytes += Buffer.byteLength(chunk, 'utf8');

          if (!foundArticle && data.includes('sqhd-h')) {
            foundArticle = true;
          }
          if (foundArticle) {
            const idx = data.indexOf('</article>');
            if (idx !== -1) {
              try { response.data.destroy(); } catch (e) {}
              finish(data.slice(0, idx + '</article>'.length));
            }
          }
        });

        response.data.on('end', () => finish(data));
        response.data.on('error', err => {
          clearStall();
          if (resolved) return;
          if (err.code === 'ERR_STREAM_PREMATURE_CLOSE') {
            finish(data);
          } else {
            resolved = true;
            reject(err);
          }
        });
      });
    } catch (error) {
      if (error.response && error.response.status === 404) return null;
      throw error;
    }
  });
}

// ============ استخراج السور ============
function extractSurahContent(html) {
  const $ = cheerio.load(html);
  $('script, style, nav, footer, header, .footer, .header, .nav, .menu, .sidebar').remove();
  $('label').each((i, el) => { $(el).replaceWith($(el).text()); });
  let text = $('body').text();
  return text.replace(/\s+/g, ' ').trim();
}

// ============ تطبيع للمقارنة ============
function normalizeForCompare(s) {
  return s.replace(/[«»]/g, '').replace(/\s+/g, ' ').trim();
}

// ============ استخراج الأحاديث ============
function extractHadithData(html) {
  const $ = cheerio.load(html);
  const article = $('article.sqhd-h').first();

  let hadithText = '', narrator = '', grade = '', scholar = '';
  let sourceBook = '', hadithNumber = '', scholarVerdict = '';

  if (article.length) {
    hadithText = article.find('.sqhd-h__t').text().trim();
    narrator = article.find('.sqhd-h__r').text().trim();
    grade = article.find('.sqhd-g').text().trim();
    article.find('.sqhd-meta > div').each((i, el) => {
      const key = $(el).find('dt').text().trim();
      const value = $(el).find('dd').text().trim();
      if (key === 'المحدث') scholar = value;
      else if (key === 'المصدر') sourceBook = value;
      else if (key === 'رقم الحديث أو الصفحة') hadithNumber = value;
      else if (key === 'خلاصة حكم المحدث') scholarVerdict = value;
    });
  }

  const descriptionRaw = $('meta[name="description"]').attr('content') || '';
  const keywordsRaw = $('meta[name="keywords"]').attr('content') || '';

  const description = descriptionRaw
    .replace(/^حديث\s+/, '')
    .replace(/\s*\|\s*شرح و تخريج.*$/, '')
    .trim();

  const parts = keywordsRaw.split(',').map(p => p.trim()).filter(Boolean);
  const prefixes = ['شرح حديث', 'صحة حديث', 'فوائد حديث', 'تخريج حديث', 'راوي حديث', 'حديث'];
  const genericSingleWords = new Set(['حديث', 'صحيح', 'حسن', 'ضعيف', 'أثر', 'مرفوع', 'موقوف']);
  const normDesc = normalizeForCompare(description);
  const normHadith = normalizeForCompare(hadithText);

  const seen = new Set();
  const cleanParts = [];

  for (let part of parts) {
    if (/^[a-zA-Z\s]+$/.test(part)) continue;
    let stripped = part;
    for (const prefix of prefixes) {
      if (stripped.startsWith(prefix + ' ')) {
        stripped = stripped.slice(prefix.length + 1).trim();
        break;
      }
    }
    if (!stripped) continue;
    const normStripped = normalizeForCompare(stripped);
    if (!normStripped) continue;

    if (normHadith && normStripped === normHadith) continue;
    if (normHadith && normHadith.length > 20 && normStripped.includes(normHadith)) continue;

    if (normDesc && normDesc.length > 15) {
      if (normStripped === normDesc) continue;
      if (normStripped.includes(normDesc)) continue;
      if (normStripped.length > 20 && normDesc.includes(normStripped)) continue;
    }

    if (genericSingleWords.has(normStripped)) continue;
    if (seen.has(normStripped)) continue;
    seen.add(normStripped);
    cleanParts.push(stripped);
  }

  if ((!hadithText || hadithText.trim().length < 5) && description) {
    hadithText = description;
  }

  return {
    hadithText, narrator, grade, scholar, sourceBook,
    hadithNumber, scholarVerdict, description,
    keywords: cleanParts.join(' | '),
  };
}

// ============ معالجة سورة ============
async function processSurah(number) {
  const url = `${BASE_URL}/${number}.html`;
  const html = await fetchPage(url);
  if (!html) return { status: 'notfound' };

  const content = extractSurahContent(html);
  const hash = sha256(content);
  const existing = db.prepare('SELECT hash FROM surahs WHERE number = ?').get(number);

  if (existing && existing.hash === hash) return { status: 'unchanged' };

  if (existing) {
    console.log(`\n🚨🚨🚨 تغير في السورة ${number}! 🚨🚨🚨`);
    console.log(`الرابط: ${url}`);
    console.log(`الهاش القديم: ${existing.hash}`);
    console.log(`الهاش الجديد: ${hash}`);
    throw new ChangeDetectedError(`تغير في السورة ${number}`, {
      type: 'surah', number, url, oldHash: existing.hash, newHash: hash
    });
  }

  const now = Date.now();
  db.prepare(`
    INSERT INTO surahs (number, content, hash, url, updated_at)
    VALUES (?, ?, ?, ?, ?)
  `).run(number, content, hash, url, now);

  return { status: 'new' };
}

// ============ معالجة حديث ============
async function processHadith(number) {
  const url = `${BASE_URL}/Hadith-${number}.html`;
  const html = await fetchHadithPage(url);
  if (!html) return { status: 'notfound' };

  const data = extractHadithData(html);
  if (!data.hadithText || data.hadithText.trim().length < 5) {
    return { status: 'empty' };
  }

  const hash = sha256(data.hadithText);
  const existing = db.prepare('SELECT hash, hadith_text FROM hadiths WHERE number = ?').get(number);

  if (existing && existing.hash === hash) return { status: 'unchanged' };

  if (existing) {
    console.log(`\n🚨🚨🚨 تغير في الحديث ${number}! 🚨🚨🚨`);
    console.log(`الرابط: ${url}`);
    console.log(`الهاش القديم: ${existing.hash}`);
    console.log(`الهاش الجديد: ${hash}`);
    console.log(`النص القديم: ${existing.hadith_text.slice(0, 150)}...`);
    console.log(`النص الجديد: ${data.hadithText.slice(0, 150)}...`);
    throw new ChangeDetectedError(`تغير في الحديث ${number}`, {
      type: 'hadith', number, url, oldHash: existing.hash, newHash: hash
    });
  }

  const now = Date.now();
  db.prepare(`
    INSERT INTO hadiths (
      number, hadith_text, narrator, grade, scholar, source_book,
      hadith_number, scholar_verdict, description, keywords, hash, url, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    number, data.hadithText, data.narrator, data.grade, data.scholar,
    data.sourceBook, data.hadithNumber, data.scholarVerdict,
    data.description, data.keywords, hash, url, now
  );

  return { status: 'new' };
}

// ============ وضع التجربة: رابط واحد ============
async function testMode(url) {
  console.log(`🧪 وضع التجربة: ${url}\n`);
  const html = await fetchHadithPage(url);
  if (!html) { console.log('❌ لم يتم جلب الصفحة'); return; }

  const data = extractHadithData(html);
  const hash = sha256(data.hadithText);

  console.log('📝 نص الحديث:\n' + data.hadithText);
  console.log('\n👤 الراوي: ' + data.narrator);
  console.log('⚖️ الحكم: ' + data.grade);
  console.log('📚 المحدث: ' + data.scholar);
  console.log('📖 المصدر: ' + data.sourceBook);
  console.log('🔢 رقم الحديث: ' + data.hadithNumber);
  console.log('📝 خلاصة الحكم: ' + data.scholarVerdict);
  console.log('🔑 الكلمات المفتاحية: ' + data.keywords);
  console.log('📄 الوصف: ' + data.description);
  console.log('🔐 الهاش: ' + hash);

  fs.writeFileSync('test-output.json', JSON.stringify({
    ...data, hash, url, bytesUsed: totalBytes, requests: totalRequests
  }, null, 2));

  console.log(`\n💾 تم حفظ النتيجة في test-output.json`);
  console.log(`📊 البيانات: ${formatBytes(totalBytes)} (${totalRequests} طلب)`);
}

// ============ وضع التجربة: نطاق ============
async function testRangeMode(start, end) {
  console.log(`🧪 وضع التجربة: الأحاديث من ${start} إلى ${end}\n`);
  const results = [];

  for (let i = start; i <= end; i++) {
    console.log(`\n${'═'.repeat(72)}`);
    console.log(`📚 حديث رقم ${i}`);
    console.log(`${'═'.repeat(72)}`);

    const url = `${BASE_URL}/Hadith-${i}.html`;
    try {
      const html = await fetchHadithPage(url);
      if (!html) {
        console.log(`⚠️ 404 - تم التخطي`);
        results.push({ number: i, url, error: '404' });
        continue;
      }

      const data = extractHadithData(html);
      const hash = sha256(data.hadithText);
      results.push({ number: i, url, ...data, hash });

      console.log(`🔗 ${url}`);
      console.log(`👤 ${data.narrator || '—'}`);
      console.log(`⚖️ ${data.grade || '—'}`);
      console.log(`📚 ${data.scholar || '—'}`);
      console.log(`📖 ${data.sourceBook || '—'}`);
      console.log(`🔢 ${data.hadithNumber || '—'}`);
      console.log(`📝 ${data.scholarVerdict || '—'}`);
      console.log(`\n📄 النص:\n${data.hadithText}`);
      console.log(`\n📝 الوصف: ${data.description || '—'}`);
      console.log(`🔑 الكلمات: ${data.keywords || '—'}`);
      console.log(`🔐 ${hash}`);
    } catch (err) {
      console.log(`❌ خطأ: ${err.message}`);
      results.push({ number: i, url, error: err.message });
    }
  }

  fs.writeFileSync('test-range-output.json', JSON.stringify(results, null, 2));
  console.log(`\n\n${'─'.repeat(72)}`);
  console.log(`💾 ${results.length} حديث في test-range-output.json`);
  console.log(`📊 ${formatBytes(totalBytes)} (${totalRequests} طلب)`);
}

// ============ تحميل السور ============
async function downloadSurahs() {
  console.log('📖 تحميل السور (1-114)...');
  const limit = pLimit(CONCURRENCY);
  const bar = new ProgressBar.SingleBar({}, ProgressBar.Presets.shades_classic);
  bar.start(TOTAL_SURAHS, 0);

  const tasks = [];
  for (let i = 1; i <= TOTAL_SURAHS; i++) {
    tasks.push(limit(async () => {
      try {
        const result = await processSurah(i);
        if (result.status === 'notfound') console.log(`\n⚠️ سورة ${i}: 404`);
      } catch (err) {
        if (err instanceof ChangeDetectedError) throw err;
        console.error(`\n❌ سورة ${i}: ${err.message}`);
      } finally {
        bar.increment();
      }
    }));
  }

  try {
    await Promise.all(tasks);
    bar.stop();
    console.log(`✅ السور خلصت. ${formatBytes(totalBytes)} (${totalRequests} طلب)\n`);
  } catch (err) {
    bar.stop();
    throw err;
  }
}

// ============ تحميل الأحاديث ============
async function downloadHadiths(fromNumber = 1) {
  console.log(`📚 تحميل الأحاديث (${fromNumber}-${TOTAL_HADITHS})...`);
  const limit = pLimit(CONCURRENCY);
  const bar = new ProgressBar.SingleBar({}, ProgressBar.Presets.shades_classic);
  bar.start(TOTAL_HADITHS - fromNumber + 1, 0);

  const BATCH_SIZE = 100;

  for (let start = fromNumber; start <= TOTAL_HADITHS; start += BATCH_SIZE) {
    const end = Math.min(start + BATCH_SIZE - 1, TOTAL_HADITHS);
    const batchTasks = [];

    for (let i = start; i <= end; i++) {
      batchTasks.push(limit(async () => {
        try {
          await processHadith(i);
        } catch (err) {
          if (err instanceof ChangeDetectedError) throw err;
          console.error(`\n❌ حديث ${i}: ${err.message}`);
        } finally {
          bar.increment();
        }
      }));
    }

    try {
      await Promise.all(batchTasks);
    } catch (err) {
      bar.stop();
      throw err;
    }

    if (end % 5000 === 0 || end === TOTAL_HADITHS) {
      bar.stop();
      console.log(`\n📊 تقدم: ${end}/${TOTAL_HADITHS} - ${formatBytes(totalBytes)} (${totalRequests} طلب)`);
      bar.start(TOTAL_HADITHS - fromNumber + 1, end - fromNumber + 1);
    }
  }

  bar.stop();
  console.log(`✅ الأحاديث خلصت. ${formatBytes(totalBytes)} (${totalRequests} طلب)\n`);
}

// ============ دورة المقارنة (السور فقط) ============
async function comparisonLoop() {
  while (true) {
    const cycleStart = Date.now();
    console.log(`\n⏱️ ${'='.repeat(50)}`);
    console.log(`⏱️ دورة المقارنة - ${new Date().toLocaleString()}`);
    console.log(`⏱️ ${'='.repeat(50)}\n`);

    for (let i = 1; i <= TOTAL_SURAHS; i++) {
      try {
        const result = await processSurah(i);
        if (result.status === 'unchanged') console.log(`✅ سورة ${i}: لم تتغير`);
        else if (result.status === 'notfound') console.log(`⚠️ سورة ${i}: 404`);
      } catch (err) {
        if (err instanceof ChangeDetectedError) {
          console.log(`\n🛑🛑🛑 توقف المقارنة! 🛑🛑🛑`);
          console.log(`السبب: ${err.message}`);
          console.log(`التفاصيل:`, JSON.stringify(err.details, null, 2));
          try { httpServer.close(); } catch (e) {}
          try { db.pragma('wal_checkpoint(TRUNCATE)'); } catch (e) {}
          try { db.close(); } catch (e) {}
          process.exit(1);
        }
        console.error(`❌ سورة ${i}: ${err.message}`);
      }
      if (i < TOTAL_SURAHS) await sleep(ONE_MINUTE_MS);
    }

    const surahTime = Date.now() - cycleStart;
    console.log(`\n⏳ السور خلصت في ${(surahTime / 60000).toFixed(1)} دقيقة`);
    console.log(`⏳ انتظار 5 ساعات قبل الدورة التالية...\n`);
    await sleep(COMPARISON_INTERVAL_MS);
  }
}

// ============ الوضع الحقيقي ============
async function realMode(options = {}) {
  const { initialOnly = false, fromHadith = 1, skipHadiths = false } = options;

  console.log('🚀 بدء الوضع الحقيقي...\n');

  await downloadSurahs();

  if (!skipHadiths) {
    await downloadHadiths(fromHadith);
  } else {
    console.log('⏭️ تم تخطي الأحاديث (--skip-hadiths)\n');
  }

  if (initialOnly) {
    console.log('✅ انتهى التحميل الأولي.');
    return;
  }

  console.log('🔄 بدء دورة المقارنة المستمرة للسور...\n');
  await comparisonLoop();
}

// ============ compare-only ============
async function compareOnlyMode() {
  console.log('🔄 وضع المقارنة فقط (بدون تحميل أولي)...\n');
  await comparisonLoop();
}

// ============ التشغيل ============
async function main() {
  const args = process.argv.slice(2);
  const getArg = (prefix) => {
    const a = args.find(x => x.startsWith(prefix));
    return a ? a.slice(prefix.length) : null;
  };

  const mode = getArg('--mode=') || 'real';
  const url = getArg('--url=');
  const rangeStr = getArg('--range=');
  const fromStr = getArg('--from=');
  const initialOnly = args.includes('--initial-only');
  const skipHadiths = args.includes('--skip-hadiths');

  if (mode === 'test') {
    if (!url) { console.error('❌ لازم --url=رابط'); process.exit(1); }
    await testMode(url);
  } else if (mode === 'range') {
    let start = 1, end = 10;
    if (rangeStr) {
      const parts = rangeStr.split('-');
      const s = parseInt(parts[0], 10);
      const e = parts[1] !== undefined ? parseInt(parts[1], 10) : s;
      if (!isNaN(s) && !isNaN(e)) { start = s; end = e; }
    }
    await testRangeMode(start, end);
  } else if (mode === 'compare-only') {
    await compareOnlyMode();
  } else {
    const fromHadith = fromStr ? parseInt(fromStr, 10) : 1;
    await realMode({
      initialOnly,
      fromHadith: isNaN(fromHadith) ? 1 : fromHadith,
      skipHadiths,
    });
  }

  try { httpServer.close(); } catch (e) {}
  try { db.pragma('wal_checkpoint(TRUNCATE)'); } catch (e) {}
  db.close();
}

main().catch(err => {
  if (err instanceof ChangeDetectedError) {
    console.log(`\n🛑 توقف بسبب تغير! ${err.message}`);
    console.log(JSON.stringify(err.details, null, 2));
  } else {
    console.error('❌ خطأ عام:', err);
  }
  try { httpServer.close(); } catch (e) {}
  try { db.pragma('wal_checkpoint(TRUNCATE)'); } catch (e) {}
  try { db.close(); } catch (e) {}
  process.exit(1);
});
