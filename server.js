require('dotenv').config();

const express = require('express');
const multer = require('multer');
const path = require('path');
const { nanoid } = require('nanoid');
const {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  DeleteObjectsCommand,
} = require('@aws-sdk/client-s3');
const { getSignedUrl } = require('@aws-sdk/s3-request-presigner');
const archiver = require('archiver');
const { Readable } = require('stream');

const app = express();
const PORT = process.env.PORT || 3000;
const BASE_URL = process.env.BASE_URL || `http://localhost:${PORT}`;
const EXPIRY_DAYS = 7;
const UPLOAD_PIN = process.env.UPLOAD_PIN || '7128';

// --- S3/R2 Client ---
const s3 = new S3Client({
  region: 'auto',
  endpoint: process.env.R2_ENDPOINT,
  credentials: {
    accessKeyId: process.env.R2_ACCESS_KEY_ID,
    secretAccessKey: process.env.R2_SECRET_ACCESS_KEY,
  },
});
const BUCKET = process.env.R2_BUCKET_NAME;

// --- Multer (memory storage) ---
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 5 * 1024 * 1024 * 1024 }, // 5 GB per file
});

// --- Middleware ---
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// --- Helper: upload buffer to R2 ---
async function uploadToR2(key, buffer, contentType) {
  await s3.send(
    new PutObjectCommand({
      Bucket: BUCKET,
      Key: key,
      Body: buffer,
      ContentType: contentType,
    })
  );
}

// --- Helper: get object stream from R2 ---
async function getR2Stream(key) {
  const resp = await s3.send(
    new GetObjectCommand({ Bucket: BUCKET, Key: key })
  );
  return resp;
}

// --- Helper: save transfer metadata as JSON in R2 ---
async function saveMetadata(transferId, metadata) {
  const key = `transfers/${transferId}/_meta.json`;
  await uploadToR2(key, Buffer.from(JSON.stringify(metadata)), 'application/json');
}

// --- Helper: load transfer metadata from R2 ---
async function loadMetadata(transferId) {
  try {
    const key = `transfers/${transferId}/_meta.json`;
    const resp = await getR2Stream(key);
    const chunks = [];
    for await (const chunk of resp.Body) {
      chunks.push(chunk);
    }
    return JSON.parse(Buffer.concat(chunks).toString('utf-8'));
  } catch (err) {
    return null;
  }
}

// =====================
//       API ROUTES
// =====================

// POST /api/verify-pin  —  check upload PIN
app.post('/api/verify-pin', (req, res) => {
  const { pin } = req.body;
  if (pin === UPLOAD_PIN) {
    return res.json({ ok: true });
  }
  res.status(401).json({ ok: false, error: 'Invalid PIN' });
});

// POST /api/upload  —  accepts multipart files, stores in R2
app.post('/api/upload', upload.array('files', 100), async (req, res) => {
  try {
    // Verify PIN
    if (req.body.pin !== UPLOAD_PIN) {
      return res.status(401).json({ error: 'Invalid PIN' });
    }

    if (!req.files || req.files.length === 0) {
      return res.status(400).json({ error: 'No files provided' });
    }

    const transferId = nanoid(10);
    const files = [];

    for (const file of req.files) {
      const safeFilename = file.originalname.replace(/[^a-zA-Z0-9._-]/g, '_');
      const key = `transfers/${transferId}/${safeFilename}`;
      await uploadToR2(key, file.buffer, file.mimetype);
      files.push({
        name: file.originalname,
        safeName: safeFilename,
        size: file.size,
        type: file.mimetype,
      });
    }

    const metadata = {
      id: transferId,
      files,
      createdAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + EXPIRY_DAYS * 86400000).toISOString(),
      totalSize: files.reduce((sum, f) => sum + f.size, 0),
    };

    await saveMetadata(transferId, metadata);

    res.json({
      transferId,
      url: `${BASE_URL}/t/${transferId}`,
      ...metadata,
    });
  } catch (err) {
    console.error('Upload error:', err);
    res.status(500).json({ error: 'Upload failed' });
  }
});

// GET /api/transfer/:id  —  return transfer metadata
app.get('/api/transfer/:id', async (req, res) => {
  const meta = await loadMetadata(req.params.id);
  if (!meta) return res.status(404).json({ error: 'Transfer not found' });

  // Check expiry
  if (new Date(meta.expiresAt) < new Date()) {
    return res.status(410).json({ error: 'Transfer has expired' });
  }

  res.json(meta);
});

// GET /api/download/:id/:filename  —  presigned redirect
app.get('/api/download/:id/:filename', async (req, res) => {
  const meta = await loadMetadata(req.params.id);
  if (!meta) return res.status(404).json({ error: 'Transfer not found' });
  if (new Date(meta.expiresAt) < new Date()) {
    return res.status(410).json({ error: 'Transfer has expired' });
  }

  const file = meta.files.find((f) => f.safeName === req.params.filename);
  if (!file) return res.status(404).json({ error: 'File not found' });

  const key = `transfers/${req.params.id}/${file.safeName}`;

  try {
    const url = await getSignedUrl(
      s3,
      new GetObjectCommand({
        Bucket: BUCKET,
        Key: key,
        ResponseContentDisposition: `attachment; filename="${file.name}"`,
      }),
      { expiresIn: 3600 }
    );
    res.redirect(url);
  } catch (err) {
    console.error('Download error:', err);
    res.status(500).json({ error: 'Download failed' });
  }
});

// GET /api/download-all/:id  —  stream a zip of all files
app.get('/api/download-all/:id', async (req, res) => {
  const meta = await loadMetadata(req.params.id);
  if (!meta) return res.status(404).json({ error: 'Transfer not found' });
  if (new Date(meta.expiresAt) < new Date()) {
    return res.status(410).json({ error: 'Transfer has expired' });
  }

  res.setHeader('Content-Type', 'application/zip');
  res.setHeader(
    'Content-Disposition',
    `attachment; filename="wexfer-${req.params.id}.zip"`
  );

  const archive = archiver('zip', { zlib: { level: 5 } });
  archive.pipe(res);

  for (const file of meta.files) {
    const key = `transfers/${req.params.id}/${file.safeName}`;
    const obj = await getR2Stream(key);
    archive.append(obj.Body, { name: file.name });
  }

  await archive.finalize();
});

// --- SPA catch-all: serve index.html for /t/:id routes ---
app.get('/t/:id', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// --- Start server ---
app.listen(PORT, () => {
  console.log(`weXfer running at ${BASE_URL}`);
});
